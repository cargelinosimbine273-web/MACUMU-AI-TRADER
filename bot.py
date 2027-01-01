import os
import json
import time
import math
import logging
import urllib.request
import urllib.error
import threading
import queue
from collections import OrderedDict
from datetime import datetime, timezone

from flask import Flask, request, jsonify
from websocket import create_connection

# MACUMU AI TRADER — Fase 1 consolidada
# Compatível com Python 3.11+ e Render. Para fila em memória, usar 1 worker Gunicorn.
app = Flask(__name__)
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper(),
                    format="%(asctime)s %(levelname)s %(threadName)s %(message)s")
log = logging.getLogger("macumu")

TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
SECRET = os.getenv("TELEGRAM_WEBHOOK_SECRET", "").strip()
PUBLIC = os.getenv("RENDER_EXTERNAL_URL", "").strip()
WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"

TIMEFRAMES = ("M1", "M5", "M15", "M30", "H1")
GRANULARITIES = {"M1": 60, "M5": 300, "M15": 900, "M30": 1800, "H1": 3600}
CACHE_TTL = {"M1": 20, "M5": 30, "M15": 45, "M30": 60, "H1": 60}
PAGE_SIZE = 8
MIN_CANDLES = 60
QUEUE_SIZE = 200
DEDUP_SIZE = 5000
MULTI_REQUEST_PAUSE = 1.2

# Estado em memória: válido para um único processo/instância.
DERIV_LOCK = threading.Lock()
CACHE_LOCK = threading.Lock()
CANDLE_CACHE = OrderedDict()
FETCH_LOCKS = {}
MAX_CACHE_ENTRIES = 100
UPDATE_QUEUE = queue.Queue(maxsize=QUEUE_SIZE)
STATE_LOCK = threading.Lock()
SEEN_UPDATES = OrderedDict()
WORKER_THREAD = None
WORKER_PID = None
WORKER_LOCK = threading.Lock()
STOP_EVENT = threading.Event()
WEBHOOK_REGISTERED = False
WEBHOOK_LOCK = threading.Lock()
LAST_UPDATE_AT = None
LAST_UPDATE_ERROR = None


def tg(method, data=None, timeout=25):
    if not TOKEN:
        raise RuntimeError("TELEGRAM_BOT_TOKEN não configurado.")
    body = json.dumps(data or {}).encode("utf-8")
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{TOKEN}/{method}",
        data=body, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            result = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            detail = json.loads(exc.read().decode("utf-8", errors="replace"))
            description = detail.get("description", "sem descrição")
        except Exception:
            description = "resposta de erro não legível"
        log.error("Telegram API | método=%s | HTTP=%s | descrição=%s", method, exc.code, description)
        raise RuntimeError(f"Telegram HTTP {exc.code}: {description}") from exc
    except Exception as exc:
        log.exception("Falha de comunicação Telegram | método=%s", method)
        raise RuntimeError("Falha de comunicação com Telegram.") from exc
    if not result.get("ok"):
        description = result.get("description", "resposta não-ok")
        log.error("Telegram API | método=%s | descrição=%s", method, description)
        raise RuntimeError(description)
    return result


def send(chat_id, message, keyboard=None):
    payload = {"chat_id": chat_id, "text": str(message)[:4000]}
    if keyboard:
        payload["reply_markup"] = {"inline_keyboard": keyboard}
    return tg("sendMessage", payload)


def answer_callback(callback_id):
    try:
        tg("answerCallbackQuery", {"callback_query_id": callback_id}, timeout=10)
    except Exception:
        log.exception("Falha ao responder ao callback.")


def deriv(data):
    with DERIV_LOCK:
        deadline = time.monotonic() + 25
        ws = create_connection(WS_URL, timeout=15)
        try:
            ws.send(json.dumps(data))
            while time.monotonic() < deadline:
                ws.settimeout(max(1, deadline - time.monotonic()))
                try:
                    result = json.loads(ws.recv())
                except Exception as exc:
                    raise RuntimeError("Tempo esgotado na consulta Deriv.") from exc
                if result.get("error"):
                    message = result["error"].get("message", "Erro Deriv")
                    raise RuntimeError(str(message)[:180])
                if result.get("req_id") == data.get("req_id"):
                    return result
            raise RuntimeError("A Deriv não respondeu dentro do prazo.")
        finally:
            try:
                ws.close()
            except Exception:
                pass


def symbols():
    response = deriv({"active_symbols": "brief", "req_id": 101})
    found = {}
    for item in response.get("active_symbols") or []:
        code = item.get("underlying_symbol") or item.get("symbol")
        name = item.get("underlying_symbol_name") or item.get("display_name") or code
        fields = " ".join(str(item.get(k) or "") for k in
                          ("market", "subgroup", "submarket", "display_name")).lower()
        if code and any(w in fields for w in
                        ("synthetic", "volatility", "boom", "crash", "step", "jump", "drift", "index")):
            found[str(code)] = str(name)
    return sorted(found.items(), key=lambda x: x[1].lower())


def _get_candle_data_impl(symbol, timeframe, force_refresh=False):
    if timeframe not in GRANULARITIES:
        raise ValueError("Temporalidade inválida.")
    key = (symbol, timeframe)
    now_mono = time.monotonic()
    if not force_refresh:
        with CACHE_LOCK:
            cached = CANDLE_CACHE.get(key)
            if cached and now_mono - cached["stored"] <= CACHE_TTL[timeframe]:
                CANDLE_CACHE.move_to_end(key)
                log.info("CACHE HIT %s/%s idade=%.2fs", symbol, timeframe, now_mono-cached["stored"])
                return [dict(x) for x in cached["candles"]], dict(cached["stats"])
        log.info("CACHE %s %s/%s", "EXPIRED" if cached else "MISS", symbol, timeframe)

    request_data = {"ticks_history": symbol, "count": 150, "end": "latest",
                    "style": "candles", "granularity": GRANULARITIES[timeframe],
                    "req_id": 102}
    response = None
    fetch_started = time.monotonic()
    for attempt in range(3):
        try:
            response = deriv(request_data)
            break
        except RuntimeError as exc:
            msg = str(exc).lower()
            limited = any(x in msg for x in ("rate limit", "too many", "429", "frequency"))
            if not limited or attempt == 2:
                raise
            time.sleep(2 * (attempt + 1))

    raw = response.get("candles") or []
    now = int(time.time())
    valid, seen = [], set()
    invalid = duplicates = open_count = 0
    gran = GRANULARITIES[timeframe]
    for item in raw:
        try:
            epoch = int(item["epoch"])
            o, h, low, c = (float(item[k]) for k in ("open", "high", "low", "close"))
            if epoch <= 0 or not all(math.isfinite(v) and v > 0 for v in (o, h, low, c)):
                raise ValueError("OHLC inválido")
            if h < max(o, c, low) or low > min(o, c, h):
                raise ValueError("OHLC inconsistente")
            if epoch in seen:
                duplicates += 1
                continue
            seen.add(epoch)
            if epoch + gran > now - 2:
                open_count += 1
                continue
            valid.append({"epoch": epoch, "open": o, "high": h, "low": low, "close": c})
        except (KeyError, TypeError, ValueError, OverflowError):
            invalid += 1
    valid.sort(key=lambda x: x["epoch"])
    stats = {"received": len(raw), "closed_valid": len(valid), "open_excluded": open_count,
             "invalid": invalid, "duplicates": duplicates, "granularity": gran,
             "fetched_at": int(time.time())}
    elapsed = time.monotonic() - fetch_started
    with CACHE_LOCK:
        CANDLE_CACHE[key] = {"stored": time.monotonic(),
                             "candles": [dict(x) for x in valid], "stats": dict(stats)}
        CANDLE_CACHE.move_to_end(key)
        while len(CANDLE_CACHE) > MAX_CACHE_ENTRIES:
            evicted, _ = CANDLE_CACHE.popitem(last=False)
            log.info("CACHE EVICT %s/%s", evicted[0], evicted[1])
    log.info("DERIV FETCH %s/%s duração=%.2fs recebidas=%s válidas=%s",
             symbol, timeframe, elapsed, len(raw), len(valid))
    return valid, stats


# Serializa pedidos da mesma chave para impedir consultas Deriv duplicadas.
_FETCH_LOCKS = {}
_FETCH_LOCKS_GUARD = threading.Lock()
def get_candle_data(symbol, timeframe, force_refresh=False):
    key = (str(symbol), timeframe)
    with _FETCH_LOCKS_GUARD:
        lock = _FETCH_LOCKS.setdefault(key, threading.Lock())
    with lock:
        return _get_candle_data_impl(symbol, timeframe, force_refresh)


def ema(values, period):
    if period <= 0 or len(values) < period:
        raise ValueError(f"Histórico insuficiente para EMA{period}.")
    value = sum(values[:period]) / period
    alpha = 2.0 / (period + 1)
    for x in values[period:]:
        value = alpha * x + (1 - alpha) * value
    return value


def ema_series(values, period):
    if period <= 0 or len(values) < period:
        raise ValueError(f"Histórico insuficiente para EMA{period}.")
    alpha = 2.0 / (period + 1)
    value = sum(values[:period]) / period
    out = [None] * (period - 1) + [value]
    for x in values[period:]:
        value = alpha * x + (1 - alpha) * value
        out.append(value)
    return out


def rsi_wilder(values, period=14):
    if len(values) <= period:
        raise ValueError("Histórico insuficiente para RSI.")
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    gain = sum(max(x, 0) for x in changes[:period]) / period
    loss = sum(max(-x, 0) for x in changes[:period]) / period
    for x in changes[period:]:
        gain = (gain * (period - 1) + max(x, 0)) / period
        loss = (loss * (period - 1) + max(-x, 0)) / period
    if loss == 0:
        return 100.0 if gain > 0 else 50.0
    if gain == 0:
        return 0.0
    return 100.0 - 100.0 / (1.0 + gain / loss)


def macd(values, fast=12, slow=26, signal_period=9):
    if len(values) < slow + signal_period:
        raise ValueError("Histórico insuficiente para MACD.")
    f, s = ema_series(values, fast), ema_series(values, slow)
    line = [a - b for a, b in zip(f, s) if a is not None and b is not None]
    signal = ema_series(line, signal_period)[-1]
    value = line[-1]
    return value, signal, value - signal


def adx(candles, period=14):
    if len(candles) < 2 * period + 1:
        raise ValueError("Histórico insuficiente para ADX.")
    trs, plus, minus = [], [], []
    for i in range(1, len(candles)):
        cur, prev = candles[i], candles[i - 1]
        up = cur["high"] - prev["high"]
        down = prev["low"] - cur["low"]
        plus.append(up if up > down and up > 0 else 0.0)
        minus.append(down if down > up and down > 0 else 0.0)
        trs.append(max(cur["high"] - cur["low"],
                       abs(cur["high"] - prev["close"]),
                       abs(cur["low"] - prev["close"])))
    tr, p, m = sum(trs[:period]), sum(plus[:period]), sum(minus[:period])

    def di(t, pdm, mdm):
        return (100 * pdm / t, 100 * mdm / t) if t else (0.0, 0.0)

    pdi, mdi = di(tr, p, m)
    dx = [100 * abs(pdi - mdi) / (pdi + mdi) if pdi + mdi else 0.0]
    for i in range(period, len(trs)):
        tr = tr - tr / period + trs[i]
        p = p - p / period + plus[i]
        m = m - m / period + minus[i]
        pdi, mdi = di(tr, p, m)
        dx.append(100 * abs(pdi - mdi) / (pdi + mdi) if pdi + mdi else 0.0)
    if len(dx) < period:
        raise ValueError("Histórico insuficiente para suavizar ADX.")
    value = sum(dx[:period]) / period
    for x in dx[period:]:
        value = (value * (period - 1) + x) / period
    return value, pdi, mdi


def candle_parts(c):
    body = abs(c["close"] - c["open"])
    span = c["high"] - c["low"]
    upper = c["high"] - max(c["open"], c["close"])
    lower = min(c["open"], c["close"]) - c["low"]
    return body, span, upper, lower


def detect_patterns(cs):
    """Dez padrões heurísticos: Doji, Hammer, Shooting Star, Inverted Hammer,
    Bullish/Bearish Engulfing, Morning/Evening Star, Three White Soldiers,
    Three Black Crows. Não são, isoladamente, sinais de negociação."""
    out = []
    if not cs:
        return out
    x = cs[-1]
    body, span, upper, lower = candle_parts(x)
    if span <= 0:
        return out
    safe = max(body, span * 0.01)
    body_low, body_high = min(x["open"], x["close"]), max(x["open"], x["close"])
    pos, ratio = (body_low - x["low"]) / span, body / span
    if ratio <= 0.10:
        out.append(("Doji", "NEUTRO", "Corpo muito pequeno face à amplitude."))

    prior = [c["close"] for c in cs[-4:-1]]
    downtrend = len(prior) == 3 and prior[0] > prior[1] > prior[2]
    uptrend = len(prior) == 3 and prior[0] < prior[1] < prior[2]
    if lower >= 2 * safe and upper <= max(.35 * safe, span * .05) and pos >= .55 and downtrend:
        out.append(("Hammer", "POTENCIAL ALTA", "Sombra inferior longa após movimento descendente."))
    if upper >= 2 * safe and lower <= max(.35 * safe, span * .05) and pos <= .35 and uptrend:
        out.append(("Shooting Star", "POTENCIAL BAIXA", "Sombra superior longa após movimento ascendente."))
    if upper >= 2 * safe and lower <= max(.35 * safe, span * .05) and pos <= .35 and downtrend:
        out.append(("Inverted Hammer", "POTENCIAL ALTA", "Sombra superior longa após movimento descendente."))

    if len(cs) >= 2:
        p = cs[-2]
        pbear, pbull = p["close"] < p["open"], p["close"] > p["open"]
        xbull, xbear = x["close"] > x["open"], x["close"] < x["open"]
        pl, ph = min(p["open"], p["close"]), max(p["open"], p["close"])
        if pbear and xbull and body_low <= pl and body_high >= ph:
            out.append(("Bullish Engulfing", "POTENCIAL ALTA", "Corpo de alta envolve o corpo anterior de baixa."))
        if pbull and xbear and body_low <= pl and body_high >= ph:
            out.append(("Bearish Engulfing", "POTENCIAL BAIXA", "Corpo de baixa envolve o corpo anterior de alta."))

    if len(cs) >= 3:
        a, b, c = cs[-3:]
        ab, ar, _, _ = candle_parts(a)
        bb, br, _, _ = candle_parts(b)
        cb, cr, _, _ = candle_parts(c)
        small = br > 0 and bb / br <= .30
        first_strong = ar > 0 and ab / ar >= .45
        last_strong = cr > 0 and cb / cr >= .40
        midpoint = (a["open"] + a["close"]) / 2
        if a["close"] < a["open"] and small and first_strong and c["close"] > c["open"] and c["close"] > midpoint and last_strong:
            out.append(("Morning Star", "POTENCIAL ALTA", "Baixa forte, vela pequena e recuperação acima do meio da primeira."))
        if a["close"] > a["open"] and small and first_strong and c["close"] < c["open"] and c["close"] < midpoint and last_strong:
            out.append(("Evening Star", "POTENCIAL BAIXA", "Alta forte, vela pequena e recuo abaixo do meio da primeira."))

        trio = cs[-3:]
        if all(z["close"] > z["open"] for z in trio):
            bodies = [candle_parts(z)[0] for z in trio]
            spans = [candle_parts(z)[1] for z in trio]
            orderly = trio[0]["close"] < trio[1]["close"] < trio[2]["close"]
            opens_inside = all(min(trio[i-1]["open"], trio[i-1]["close"]) <= trio[i]["open"] <=
                               max(trio[i-1]["open"], trio[i-1]["close"]) for i in (1, 2))
            strong = all(s > 0 and b / s >= .50 for b, s in zip(bodies, spans))
            shadows = all(candle_parts(z)[2] <= max(candle_parts(z)[0] * .5, 1e-12) for z in trio)
            if orderly and opens_inside and strong and shadows:
                out.append(("Three White Soldiers", "POTENCIAL ALTA", "Três velas de alta com fechos crescentes."))
        if all(z["close"] < z["open"] for z in trio):
            bodies = [candle_parts(z)[0] for z in trio]
            spans = [candle_parts(z)[1] for z in trio]
            orderly = trio[0]["close"] > trio[1]["close"] > trio[2]["close"]
            opens_inside = all(min(trio[i-1]["open"], trio[i-1]["close"]) <= trio[i]["open"] <=
                               max(trio[i-1]["open"], trio[i-1]["close"]) for i in (1, 2))
            strong = all(s > 0 and b / s >= .50 for b, s in zip(bodies, spans))
            shadows = all(candle_parts(z)[3] <= max(candle_parts(z)[0] * .5, 1e-12) for z in trio)
            if orderly and opens_inside and strong and shadows:
                out.append(("Three Black Crows", "POTENCIAL BAIXA", "Três velas de baixa com fechos decrescentes."))
    return out


def pattern_text(cs):
    found = detect_patterns(cs)
    if not found:
        return "Padrões nas últimas velas: nenhum dos 10 padrões foi reconhecido."
    return "Padrões reconhecidos nas últimas velas:\n" + "\n".join(
        f"• {name} — {direction}. {detail}" for name, direction, detail in found)


def indicator_snapshot(cs):
    closes = [c["close"] for c in cs]
    e9, e21, e50 = ema(closes, 9), ema(closes, 21), ema(closes, 50)
    rsi = rsi_wilder(closes)
    macd_value, macd_signal, histogram = macd(closes)
    adx_value, plus_di, minus_di = adx(cs)
    diff = (e9 - e21) / e21 * 100 if e21 else 0.0
    return {"e9": e9, "e21": e21, "e50": e50, "rsi": rsi,
            "macd_value": macd_value, "macd_signal": macd_signal,
            "histogram": histogram, "adx_value": adx_value,
            "plus_di": plus_di, "minus_di": minus_di, "diff": diff}


def _confirmed_pivots(cs, left=2, right=2, lookback=80):
    """Pivôs confirmados; right candles evitam usar extremos ainda não confirmados."""
    begin = max(left, len(cs) - lookback)
    highs, lows = [], []
    for i in range(begin, len(cs) - right):
        h, lo = cs[i]["high"], cs[i]["low"]
        window = cs[i-left:i+right+1]
        if h == max(x["high"] for x in window) and sum(x["high"] == h for x in window) == 1:
            highs.append((i, h))
        if lo == min(x["low"] for x in window) and sum(x["low"] == lo for x in window) == 1:
            lows.append((i, lo))
    return highs, lows


def market_structure(cs):
    """Classifica HH/HL ou LH/LL usando pivôs já confirmados."""
    highs, lows = _confirmed_pivots(cs)
    if len(highs) < 2 or len(lows) < 2:
        return {"bias": 0, "label": "estrutura inconclusiva", "detail": "Pivôs confirmados insuficientes."}
    hh = highs[-1][1] > highs[-2][1]
    hl = lows[-1][1] > lows[-2][1]
    lh = highs[-1][1] < highs[-2][1]
    ll = lows[-1][1] < lows[-2][1]
    if hh and hl:
        return {"bias": 1, "label": "HH + HL (estrutura ascendente)", "detail": "Máximos e mínimos mais altos."}
    if lh and ll:
        return {"bias": -1, "label": "LH + LL (estrutura descendente)", "detail": "Máximos e mínimos mais baixos."}
    return {"bias": 0, "label": "estrutura mista/lateral", "detail": "Máximos e mínimos sem sequência direccional concordante."}


def detect_fvg(cs, recent=8):
    """Detecta desequilíbrios clássicos de 3 velas apenas em velas fechadas."""
    found = []
    first = max(2, len(cs) - recent)
    for i in range(first, len(cs)):
        older, newer = cs[i-2], cs[i]
        if newer["low"] > older["high"]:
            found.append({"direction": 1, "low": older["high"], "high": newer["low"], "index": i})
        elif newer["high"] < older["low"]:
            found.append({"direction": -1, "low": newer["high"], "high": older["low"], "index": i})
    if not found:
        return {"bias": 0, "label": "nenhum FVG recente", "zone": None}
    fvg = found[-1]
    price = cs[-1]["close"]
    # FVG só contribui se ainda não foi totalmente atravessado/inutilizado.
    if fvg["direction"] == 1 and price >= fvg["low"]:
        bias, label = 1, "FVG de alta recente"
    elif fvg["direction"] == -1 and price <= fvg["high"]:
        bias, label = -1, "FVG de baixa recente"
    else:
        bias, label = 0, "FVG recente mitigado/sem confirmação"
    return {"bias": bias, "label": label, "zone": (fvg["low"], fvg["high"])}


def liquidity_engine(cs, lookback=80):
    """Identifica pools BSL/SSL por pivôs confirmados e sweeps recentes.

    É uma aproximação baseada apenas em OHLC público; não observa ordens
    institucionais nem o livro de ordens da Deriv.
    """
    highs, lows = _confirmed_pivots(cs, lookback=lookback)
    price = cs[-1]["close"]
    recent_ranges = [c["high"] - c["low"] for c in cs[-21:-1]]
    avg_range = sum(recent_ranges) / len(recent_ranges) if recent_ranges else price * 0.001
    tolerance = max(avg_range * 0.12, price * 1e-8)

    def nearest_pool(pivots, side):
        candidates = [v for _, v in pivots if (v > price if side == "BSL" else v < price)]
        if not candidates:
            return None, 0
        candidates.sort()
        clusters = []
        for value in candidates:
            match = next((g for g in clusters if abs(sum(g)/len(g)-value) <= tolerance), None)
            if match is None:
                clusters.append([value])
            else:
                match.append(value)
        best = max(clusters, key=lambda g: (len(g), -abs(sum(g)/len(g)-price)))
        return sum(best) / len(best), len(best)

    bsl, bsl_hits = nearest_pool(highs, "BSL")
    ssl, ssl_hits = nearest_pool(lows, "SSL")
    sweep_high = sweep_low = False
    for c in cs[-4:]:
        if bsl is not None and c["high"] > bsl and c["close"] < bsl:
            sweep_high = True
        if ssl is not None and c["low"] < ssl and c["close"] > ssl:
            sweep_low = True
    quality_hits = max(bsl_hits, ssl_hits)
    quality = "pool agrupado" if quality_hits >= 2 else "nível swing individual" if bsl is not None or ssl is not None else "sem pool activo claro"
    bias = 1 if sweep_low and not sweep_high else -1 if sweep_high and not sweep_low else 0
    return {"bsl": bsl, "ssl": ssl, "bsl_hits": bsl_hits, "ssl_hits": ssl_hits,
            "sweep_high": sweep_high, "sweep_low": sweep_low,
            "bias": bias, "quality": quality}


def analyse_smart_money(cs, structure=None, fvg=None):
    """Confluência SMC heurística: liquidez, sweep, estrutura, FVG e OB."""
    structure = structure or market_structure(cs)
    fvg = fvg or detect_fvg(cs)
    liquidity = liquidity_engine(cs)
    last = cs[-1]
    highs, lows = _confirmed_pivots(cs)
    bos = 0
    if highs and last["close"] > highs[-1][1]:
        bos = 1
    elif lows and last["close"] < lows[-1][1]:
        bos = -1
    # Order Block candidato: última vela contrária antes de deslocamento
    # que fecha para além do extremo anterior. Limita-se a 16 velas recentes.
    ob = None
    for i in range(len(cs)-2, max(-1, len(cs)-18), -1):
        origin, impulse = cs[i], cs[i+1]
        if impulse["close"] > impulse["open"] and origin["close"] < origin["open"] and impulse["close"] > origin["high"]:
            ob = {"direction": 1, "low": origin["low"], "high": origin["open"]}
            break
        if impulse["close"] < impulse["open"] and origin["close"] > origin["open"] and impulse["close"] < origin["low"]:
            ob = {"direction": -1, "low": origin["open"], "high": origin["high"]}
            break
    swing_high = highs[-1][1] if highs else max(c["high"] for c in cs[-30:])
    swing_low = lows[-1][1] if lows else min(c["low"] for c in cs[-30:])
    midpoint = (swing_high + swing_low) / 2
    premium_discount = "discount" if last["close"] < midpoint else "premium"
    score = 0
    score += 2 * liquidity["bias"]
    score += 2 * bos
    score += structure["bias"]
    score += fvg["bias"]
    if ob and ob["direction"] == 1 and last["close"] >= ob["low"]:
        score += 1
    elif ob and ob["direction"] == -1 and last["close"] <= ob["high"]:
        score -= 1
    if premium_discount == "discount":
        score += 0.5
    else:
        score -= 0.5
    bias = 1 if score >= 2 else -1 if score <= -2 else 0
    return {"bias": bias, "score": score, "liquidity": liquidity,
            "liquidity_quality": liquidity["quality"], "bos": bos,
            "order_block": ob, "premium_discount": premium_discount}


def evaluate_snapshot(cs):
    if len(cs) < MIN_CANDLES:
        raise ValueError("Histórico insuficiente para avaliação.")
    v = indicator_snapshot(cs)
    e9, e21, e50 = v["e9"], v["e21"], v["e50"]
    rsi, diff = v["rsi"], v["diff"]
    hist = v["histogram"]
    adx_value = min(100.0, max(0.0, v["adx_value"]))
    plus_di, minus_di = v["plus_di"], v["minus_di"]
    last = cs[-1]

    ema_score = (12 if e9 > e21 else -12 if e9 < e21 else 0)
    ema_score += (10 if e21 > e50 else -10 if e21 < e50 else 0)
    ema_score += (8 if diff >= .025 else -8 if diff <= -.025 else 0)
    rsi_score = 12 if 52 <= rsi <= 68 else -12 if 32 <= rsi <= 48 else 0
    macd_score = 15 if hist > 0 else -15 if hist < 0 else 0
    di_score = 15 if plus_di > minus_di * 1.10 else -15 if minus_di > plus_di * 1.10 else 0
    price_score = 8 if last["close"] > e50 else -8 if last["close"] < e50 else 0
    structure = market_structure(cs)
    fvg = detect_fvg(cs)
    smc = analyse_smart_money(cs, structure, fvg)
    structure_score = 10 * structure["bias"]
    fvg_score = 5 * fvg["bias"]
    smc_score = 5 * smc["bias"]
    raw = (ema_score + rsi_score + macd_score + di_score + price_score
           + structure_score + fvg_score + smc_score)
    factor = .40 if adx_value < 15 else .48 if adx_value < 20 else .55 if adx_value < 25 else 1.0 if adx_value < 40 else 1.05
    score = max(-100.0, min(100.0, raw * factor))

    patterns = detect_patterns(cs)
    directions = {1 if d == "POTENCIAL ALTA" else -1
                  for _, d, _ in patterns if d in ("POTENCIAL ALTA", "POTENCIAL BAIXA")}
    confirmation = "nenhuma"
    # Só confirmar se todos os padrões direccionais concordarem.
    if len(directions) == 1:
        direction = next(iter(directions))
        if direction == 1 and score >= 30:
            score = min(100.0, score + 4)
            confirmation = "confirmação potencial de alta"
        elif direction == -1 and score <= -30:
            score = max(-100.0, score - 4)
            confirmation = "confirmação potencial de baixa"

    recent_ranges = [c["high"] - c["low"] for c in cs[-21:-1]]
    current_range = last["high"] - last["low"]
    median_range = sorted(recent_ranges)[len(recent_ranges)//2] if recent_ranges else 0
    shock = median_range > 0 and current_range > 4 * median_range
    decision = "WAIT" if shock else "RISE" if score >= 35 else "FALL" if score <= -35 else "WAIT"
    confidence = min(95.0, abs(score))
    if decision == "WAIT":
        confidence = min(49.0, confidence)
    return {**v, "adx_value": adx_value, "score": score, "confidence": confidence,
            "decision": decision, "components": {"EMA": ema_score, "RSI": rsi_score,
            "MACD": macd_score, "DI": di_score, "preço/EMA50": price_score,
            "estrutura": structure_score, "FVG": fvg_score, "SMC": smc_score},
            "structure": structure, "fvg": fvg, "smc": smc,
            "pattern_confirmation": confirmation, "patterns": patterns, "shock": shock}


def analyse(symbol, timeframe):
    cs, stats = get_candle_data(symbol, timeframe)
    if len(cs) < MIN_CANDLES:
        return "WAIT", (f"Histórico insuficiente: {len(cs)} velas fechadas válidas; "
                        f"são necessárias pelo menos {MIN_CANDLES}. "
                        f"Recebidas {stats['received']}; abertas excluídas {stats['open_excluded']}; "
                        f"inválidas {stats['invalid']}; duplicadas {stats['duplicates']}.")
    r = evaluate_snapshot(cs)
    last = cs[-1]
    direction = "alta" if last["close"] > last["open"] else "baixa" if last["close"] < last["open"] else "neutra"
    ema_read = "alinhamento ascendente" if r["e9"] > r["e21"] > r["e50"] else \
               "alinhamento descendente" if r["e9"] < r["e21"] < r["e50"] else "sem alinhamento completo"
    adx_read = "forte" if r["adx_value"] >= 25 else "fraca" if r["adx_value"] < 20 else "intermédia"
    di_read = "+DI acima de -DI" if r["plus_di"] > r["minus_di"] else \
              "-DI acima de +DI" if r["minus_di"] > r["plus_di"] else "DI equilibrados"
    components = " | ".join(f"{k}: {v:+d}" for k, v in r["components"].items())
    report = (
        f"Dados: {len(cs)} velas fechadas válidas. Última vela: {direction}.\n"
        f"EMA9/EMA21: {r['diff']:+.3f}%. EMA9: {r['e9']:.5f} | EMA21: {r['e21']:.5f} | "
        f"EMA50: {r['e50']:.5f} ({ema_read}).\n"
        f"RSI Wilder: {r['rsi']:.1f}.\n"
        f"MACD: {r['macd_value']:.6f} | Sinal: {r['macd_signal']:.6f} | "
        f"Histograma: {r['histogram']:.6f}.\n"
        f"ADX: {r['adx_value']:.1f} ({adx_read}; mede força, não direcção) | "
        f"+DI: {r['plus_di']:.1f} | -DI: {r['minus_di']:.1f} ({di_read}).\n"
        f"Pontuação: {r['score']:+.1f}/100 | Confiança técnica: {r['confidence']:.0f}/100.\n"
        f"Alerta de vela anormal: {'SIM — decisão bloqueada para WAIT' if r['shock'] else 'não'}.\n"
        f"Componentes: {components}.\n"
        f"Estrutura: {r['structure']['label']} ({r['structure']['detail']})\n"
        f"FVG: {r['fvg']['label']}" + (f" | zona {r['fvg']['zone'][0]:.5f}–{r['fvg']['zone'][1]:.5f}" if r['fvg']['zone'] else "") + "\n"
        f"SMC: {r['smc']['liquidity_quality']} | BSL: {r['smc']['liquidity']['bsl']} | "
        f"SSL: {r['smc']['liquidity']['ssl']} | Sweep BSL: {r['smc']['liquidity']['sweep_high']} | "
        f"Sweep SSL: {r['smc']['liquidity']['sweep_low']} | BOS: {r['smc']['bos']} | "
        f"Zona: {r['smc']['premium_discount']} | OB: {r['smc']['order_block']}\n"
        f"Confirmação de padrão: {r['pattern_confirmation']}.\n\n"
        f"{pattern_text(cs)}\n\nConfiança técnica não é probabilidade de lucro.")
    return r["decision"], report


def analyse_multi_timeframe(symbol):
    weights = {"H1": .30, "M30": .25, "M15": .20, "M5": .15, "M1": .10}
    order = ("H1", "M30", "M15", "M5", "M1")
    results, errors = {}, {}
    for i, tf in enumerate(order):
        try:
            cache_fresh = False
            with CACHE_LOCK:
                item = CANDLE_CACHE.get((str(symbol), tf))
                cache_fresh = bool(item and time.monotonic()-item["stored"] <= CACHE_TTL[tf])
            candles, _ = get_candle_data(symbol, tf)
            if i and not cache_fresh:
                time.sleep(MULTI_REQUEST_PAUSE)
            if len(candles) < MIN_CANDLES:
                errors[tf] = f"histórico insuficiente ({len(candles)} velas)"
            else:
                results[tf] = evaluate_snapshot(candles)
        except Exception:
            log.exception("Erro na análise multitemporal %s/%s", symbol, tf)
            errors[tf] = "consulta indisponível"
    if not results:
        raise RuntimeError("Sem dados suficientes em qualquer temporalidade.")

    available = sum(weights[t] for t in results)
    score = sum(weights[t] * results[t]["score"] for t in results) / available
    coverage = available * 100
    bullish = sum(r["decision"] == "RISE" for r in results.values())
    bearish = sum(r["decision"] == "FALL" for r in results.values())
    waiting = sum(r["decision"] == "WAIT" for r in results.values())
    higher = [results[t]["decision"] for t in ("H1", "M30") if t in results and results[t]["decision"] != "WAIT"]
    same_higher = bool(higher) and len(set(higher)) == 1
    if coverage < 60 or not same_higher:
        decision = "WAIT"
    elif score >= 35 and bearish <= 1:
        decision = "RISE"
    elif score <= -35 and bullish <= 1:
        decision = "FALL"
    else:
        decision = "WAIT"
    confidence = min(95.0, abs(score) * available)
    if decision == "WAIT":
        confidence = min(49.0, confidence)
    all_five = len(results) == 5
    level = "ALTA" if all_five and confidence >= 65 and decision != "WAIT" else \
            "MÉDIA" if coverage >= 80 and confidence >= 45 and decision != "WAIT" else "BAIXA"

    lines = [f"🧭 ANÁLISE MULTITEMPORAL — {symbol}", ""]
    for tf in order:
        r = results.get(tf)
        if not r:
            lines.append(f"{tf}: {errors.get(tf, 'sem dados')} | peso {weights[tf]*100:.0f}%")
        else:
            lines.append(f"{tf}: {r['decision']} | pontuação {r['score']:+.1f} | "
                         f"EMA9/21 {r['diff']:+.3f}% | RSI {r['rsi']:.1f} | "
                         f"ADX {r['adx_value']:.1f} | estrutura {r['structure']['bias']:+d} | "
                         f"FVG {r['fvg']['bias']:+d} | peso {weights[tf]*100:.0f}%")
    lines += ["", f"Pontuação ponderada: {score:+.1f}/100.",
              f"Cobertura: {coverage:.0f}% ({len(results)}/5 temporalidades).",
              f"Confluência: {bullish} RISE | {bearish} FALL | {waiting} WAIT.",
              f"DECISÃO AGREGADA: {decision} | Confiança técnica: {confidence:.0f}/100 | Nível: {level}.",
              "ADX mede força, não direcção. Confiança técnica não é probabilidade de lucro.",
              "⚠️ Análise experimental; não é garantia de lucro. Testa em conta demo."]
    if not all_five:
        lines.append("⚠️ Faltam temporalidades; cobertura incompleta.")
    return "\n".join(lines)


def main_keyboard():
    return [[{"text": "📊 OBTER SINAL", "callback_data": "markets:0"}],
            [{"text": "📈 VER MERCADOS", "callback_data": "markets:0"}],
            [{"text": "🧭 ANÁLISE MULTITEMPORAL", "callback_data": "markets_multi:0"}],
            [{"text": "ℹ️ AJUDA", "callback_data": "help"}]]


def show_markets(chat_id, page=0, multi=False):
    available = symbols()
    if not available:
        send(chat_id, "Não foram encontrados índices sintéticos neste momento.")
        return
    pages = (len(available) + PAGE_SIZE - 1) // PAGE_SIZE
    page = max(0, min(int(page), pages - 1))
    selected = available[page * PAGE_SIZE:(page + 1) * PAGE_SIZE]
    keyboard = [[{"text": f"{name} ({code})"[:60],
                  "callback_data": f"market_multi:{code}" if multi else f"market:{code}"}]
                for code, name in selected]
    nav = []
    if page > 0:
        nav.append({"text": "⬅️ Anterior", "callback_data": f"markets_multi:{page-1}" if multi else f"markets:{page-1}"})
    if page < pages - 1:
        nav.append({"text": "Seguinte ➡️", "callback_data": f"markets_multi:{page+1}" if multi else f"markets:{page+1}"})
    if nav:
        keyboard.append(nav)
    keyboard.append([{"text": "🏠 Menu principal", "callback_data": "home"}])
    send(chat_id, f"📈 Escolhe o índice sintético:\nPágina {page+1} de {pages} • {len(available)} mercados.", keyboard)


def show_timeframes(chat_id, symbol):
    keyboard = [[{"text": tf, "callback_data": f"time:{symbol}:{tf}"} for tf in TIMEFRAMES[:3]],
                [{"text": tf, "callback_data": f"time:{symbol}:{tf}"} for tf in TIMEFRAMES[3:]],
                [{"text": "🔙 Voltar aos mercados", "callback_data": "markets:0"}]]
    send(chat_id, f"Mercado seleccionado: {symbol}\nEscolhe a temporalidade:", keyboard)


def run_analysis(chat_id, symbol, timeframe):
    send(chat_id, f"⏳ A analisar {symbol} em {timeframe}. Aguarda...")
    try:
        decision, explanation = analyse(symbol, timeframe)
        send(chat_id, f"🤖 MACUMU AI TRADER\n\nMercado: {symbol}\nTemporalidade: {timeframe}\n"
                       f"Decisão: {decision}\n\n{explanation}\n\n"
                       "⚠️ Análise experimental; não é aconselhamento financeiro nem garantia de lucro. Testa em conta demo.",
             [[{"text": "🔄 Novo sinal", "callback_data": "markets:0"}],
              [{"text": "🏠 Menu principal", "callback_data": "home"}]])
    except Exception:
        log.exception("Falha na análise individual.")
        send(chat_id, "Não foi possível concluir a análise. Tenta novamente mais tarde.")


def run_multi_analysis(chat_id, symbol):
    send(chat_id, f"⏳ A comparar H1, M30, M15, M5 e M1 de {symbol}. As consultas serão controladas...")
    try:
        report = analyse_multi_timeframe(symbol)
        send(chat_id, "🤖 MACUMU AI TRADER\n\n" + report,
             [[{"text": "🔄 Nova análise multitemporal", "callback_data": f"multi:{symbol}"}],
              [{"text": "📊 Sinal individual", "callback_data": "markets:0"}],
              [{"text": "🏠 Menu principal", "callback_data": "home"}]])
    except Exception:
        log.exception("Falha na análise multitemporal.")
        send(chat_id, "Não foi possível concluir a análise multitemporal. Tenta novamente mais tarde.")


def candle_diagnostic(symbol, timeframe):
    candles, st = get_candle_data(symbol, timeframe)
    lines = [f"🔎 DIAGNÓSTICO — {symbol}/{timeframe}",
             f"Recebidas: {st['received']} | Fechadas válidas: {st['closed_valid']}",
             f"Abertas excluídas: {st['open_excluded']} | Inválidas: {st['invalid']} | Duplicadas: {st['duplicates']}"]
    if candles:
        c = candles[-1]
        opened = datetime.fromtimestamp(c["epoch"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        closed = datetime.fromtimestamp(c["epoch"] + st["granularity"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        lines += ["", f"Última vela fechada: {opened} → {closed}",
                  f"O:{c['open']} H:{c['high']} L:{c['low']} C:{c['close']}",
                  pattern_text(candles), "Últimas três velas:"]
        for x in candles[-3:]:
            stamp = datetime.fromtimestamp(x["epoch"], timezone.utc).strftime("%H:%M:%S UTC")
            lines.append(f"{stamp} | O:{x['open']} H:{x['high']} L:{x['low']} C:{x['close']}")
    else:
        lines.append("Nenhuma vela fechada válida.")
    return "\n".join(lines)


def handle_message(message):
    chat_id = message.get("chat", {}).get("id")
    txt = (message.get("text") or "").strip()
    if not chat_id or not txt:
        return
    cmd = txt.split()[0].split("@")[0].lower()
    parts = txt.split()
    log.info("COMANDO RECEBIDO | comando=%s | chat_id=%s", cmd, chat_id)
    if cmd == "/start":
        send(chat_id, "🤖 MACUMU AI TRADER\n\nBem-vindo! Escolhe OBTER SINAL.\n"
                      "Comandos: /diagnostico R_100 M15 | /padroes R_100 M5 | /multi R_100", main_keyboard())
    elif cmd in ("/help", "/ajuda"):
        send(chat_id, "Escolhe OBTER SINAL para um período ou ANÁLISE MULTITEMPORAL.\n"
                      "RISE = subida; FALL = descida; WAIT = aguardar.\n"
                      "/diagnostico R_100 M15\n/padroes R_100 M5\n"
                      "A análise combina EMA, RSI, MACD e DI; ADX mede força.", main_keyboard())
    elif cmd == "/multi":
        if len(parts) != 2:
            send(chat_id, "Formato: /multi R_100")
        else:
            run_multi_analysis(chat_id, parts[1].upper())
    elif cmd == "/markets":
        show_markets(chat_id)
    elif cmd in ("/diagnostico", "/diagnóstico", "/padroes", "/padrões"):
        if len(parts) != 3 or parts[2].upper() not in TIMEFRAMES:
            send(chat_id, "Formato: /diagnostico R_100 M15 ou /padroes R_100 M5")
        else:
            symbol, tf = parts[1].upper(), parts[2].upper()
            try:
                if cmd in ("/diagnostico", "/diagnóstico"):
                    send(chat_id, candle_diagnostic(symbol, tf))
                else:
                    candles, st = get_candle_data(symbol, tf)
                    send(chat_id, f"🕯️ PADRÕES — {symbol}/{tf}\nVelas válidas: {st['closed_valid']}\n\n"
                                  f"{pattern_text(candles)}\n\nOs padrões são heurísticos e não alteram sinais isoladamente.")
            except Exception:
                log.exception("Erro no comando de diagnóstico.")
                send(chat_id, "Não foi possível concluir o diagnóstico. Tenta novamente.")
    elif cmd in ("/signals", "/sinal"):
        if len(parts) != 3 or parts[2].upper() not in TIMEFRAMES:
            send(chat_id, "Formato: /signals R_100 M1")
        else:
            run_analysis(chat_id, parts[1].upper(), parts[2].upper())
    else:
        send(chat_id, "Usa os botões abaixo para obter um sinal.", main_keyboard())


def handle_callback(callback):
    callback_id = callback.get("id")
    data = callback.get("data", "")
    chat_id = callback.get("message", {}).get("chat", {}).get("id")
    if not callback_id or not chat_id:
        return
    answer_callback(callback_id)
    try:
        if data == "home":
            send(chat_id, "🤖 MACUMU AI TRADER\n\nO que pretendes fazer?", main_keyboard())
        elif data == "help":
            send(chat_id, "1. Clica OBTER SINAL. 2. Escolhe o índice. 3. Escolhe a temporalidade.\n"
                          "ADX mede força, não direcção.", main_keyboard())
        elif data.startswith("markets_multi:"):
            show_markets(chat_id, int(data.split(":", 1)[1]), True)
        elif data.startswith("markets:"):
            show_markets(chat_id, int(data.split(":", 1)[1]))
        elif data.startswith("market_multi:"):
            run_multi_analysis(chat_id, data.split(":", 1)[1])
        elif data.startswith("multi:"):
            run_multi_analysis(chat_id, data.split(":", 1)[1])
        elif data.startswith("market:"):
            show_timeframes(chat_id, data.split(":", 1)[1])
        elif data.startswith("time:"):
            _, symbol, tf = data.split(":")
            if tf not in TIMEFRAMES:
                send(chat_id, "Temporalidade inválida.", main_keyboard())
            else:
                run_analysis(chat_id, symbol, tf)
        else:
            send(chat_id, "Opção não reconhecida.", main_keyboard())
    except Exception:
        log.exception("Erro ao processar botão.")
        send(chat_id, "Ocorreu um erro ao processar a opção. Tenta novamente.", main_keyboard())


def remember_update(update_id):
    """Deduplicação em memória, limitada para evitar crescimento sem fim."""
    if update_id is None:
        return False
    with STATE_LOCK:
        if update_id in SEEN_UPDATES:
            return True
        SEEN_UPDATES[update_id] = time.time()
        while len(SEEN_UPDATES) > DEDUP_SIZE:
            SEEN_UPDATES.popitem(last=False)
    return False


def process_update(update):
    global LAST_UPDATE_AT, LAST_UPDATE_ERROR
    try:
        message = update.get("message") or update.get("edited_message")
        callback = update.get("callback_query")
        if message:
            handle_message(message)
        elif callback:
            handle_callback(callback)
        LAST_UPDATE_ERROR = None
    except Exception as exc:
        LAST_UPDATE_ERROR = type(exc).__name__
        log.exception("Falha ao processar update Telegram.")
    finally:
        LAST_UPDATE_AT = int(time.time())


def worker_loop():
    log.info("Worker de actualizações iniciado.")
    while not STOP_EVENT.is_set():
        try:
            update = UPDATE_QUEUE.get(timeout=1)
        except queue.Empty:
            continue
        try:
            process_update(update)
        finally:
            UPDATE_QUEUE.task_done()


def start_worker():
    """Start one queue worker in the current Gunicorn worker process.

    Never start background threads while importing this module: Gunicorn may
    import/preload the app in its master process before forking workers.
    Threads do not survive fork, which previously left webhooks queued forever.
    """
    global WORKER_THREAD, WORKER_PID
    current_pid = os.getpid()
    with WORKER_LOCK:
        if WORKER_PID == current_pid and WORKER_THREAD and WORKER_THREAD.is_alive():
            return
        # A forked child must own fresh thread state.
        WORKER_THREAD = None
        WORKER_PID = current_pid
        STOP_EVENT.clear()
        WORKER_THREAD = threading.Thread(
            target=worker_loop, name="telegram-update-worker", daemon=True
        )
        WORKER_THREAD.start()
        log.info("Worker de actualizações iniciado no processo PID %s.", current_pid)


def ensure_runtime_started():
    """Ensure runtime services are started inside the serving process."""
    start_worker()
    if os.getenv("REGISTER_WEBHOOK_ON_START", "1").strip() == "1":
        register_webhook()


@app.before_request
def initialize_runtime_for_serving_process():
    # First HTTP request runs inside the actual Gunicorn serving worker.
    ensure_runtime_started()


@app.get("/")
def home():
    return jsonify(service="MACUMU AI TRADER", status="online")


@app.get("/health")
def health():
    alive = bool(WORKER_THREAD and WORKER_THREAD.is_alive())
    status = "ok" if alive else "degraded"
    return jsonify(status=status, worker_alive=alive,
                   queue_size=UPDATE_QUEUE.qsize(), queue_capacity=QUEUE_SIZE), (200 if alive else 503)


@app.post("/telegram-webhook")
def webhook():
    if SECRET and request.headers.get("X-Telegram-Bot-Api-Secret-Token", "") != SECRET:
        return jsonify(ok=False, error="forbidden"), 403
    update = request.get_json(silent=True)
    if not isinstance(update, dict):
        return jsonify(ok=False, error="invalid_json"), 400
    update_id = update.get("update_id")
    if remember_update(update_id):
        return jsonify(ok=True, duplicate=True), 200
    try:
        UPDATE_QUEUE.put_nowait(update)
    except queue.Full:
        # 503 solicita ao Telegram que tente entregar novamente.
        with STATE_LOCK:
            if update_id is not None:
                SEEN_UPDATES.pop(update_id, None)
        log.error("Fila cheia; update rejeitado para nova tentativa do Telegram.")
        return jsonify(ok=False, error="queue_full"), 503
    return jsonify(ok=True, queued=True), 200


def register_webhook():
    global WEBHOOK_REGISTERED
    if not TOKEN or not PUBLIC:
        log.warning("TELEGRAM_BOT_TOKEN ou RENDER_EXTERNAL_URL em falta; webhook não registado.")
        return
    with WEBHOOK_LOCK:
        if WEBHOOK_REGISTERED:
            return
        payload = {"url": PUBLIC.rstrip("/") + "/telegram-webhook",
                   "allowed_updates": ["message", "edited_message", "callback_query"]}
        if SECRET:
            payload["secret_token"] = SECRET
        try:
            tg("setWebhook", payload)
            WEBHOOK_REGISTERED = True
            log.info("Webhook Telegram registado.")
        except Exception:
            log.exception("Falha ao registar webhook.")


# O worker e o webhook são iniciados por initialize_runtime_for_serving_process,
# dentro do processo que efectivamente atende os pedidos HTTP.
# Configure Gunicorn com --workers 1: fila e deduplicação são em memória.
