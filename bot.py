import os
import json
import time
import math
import logging
import threading
import queue
import urllib.request
import urllib.error
from collections import OrderedDict
from datetime import datetime, timezone

from flask import Flask, request, jsonify
from websocket import create_connection, WebSocketTimeoutException

# MACUMU AI TRADER — single-process Render deployment
# Uses closed candles only. Smart Money concepts are price-action heuristics,
# not evidence of actual institutional orders or guaranteed trade outcomes.

app = Flask(__name__)
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("macumu")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_WEBHOOK_SECRET = os.getenv("TELEGRAM_WEBHOOK_SECRET", "").strip()
RENDER_EXTERNAL_URL = os.getenv("RENDER_EXTERNAL_URL", "").strip().rstrip("/")
DERIV_WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"

TIMEFRAMES = {"M1": 60, "M5": 300, "M15": 900, "M30": 1800, "H1": 3600}
CACHE_TTL = {"M1": 20, "M5": 30, "M15": 45, "M30": 60, "H1": 60}
PAGE_SIZE = 8
MIN_CANDLES = 60
QUEUE_SIZE = 200
DEDUP_SIZE = 5000
MULTI_REQUEST_PAUSE = 1.2

deriv_lock = threading.Lock()
cache_lock = threading.Lock()
cache = OrderedDict()
key_locks_guard = threading.Lock()
key_locks = {}
request_id = 100
update_queue = queue.Queue(maxsize=QUEUE_SIZE)
seen_updates = OrderedDict()
seen_lock = threading.Lock()
worker_started = False
worker_guard = threading.Lock()
webhook_registered = False
webhook_guard = threading.Lock()


def tg(method, payload):
    if not TELEGRAM_BOT_TOKEN:
        raise RuntimeError("TELEGRAM_BOT_TOKEN não configurado no Render.")
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/{method}",
        data=data, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=25) as response:
            result = json.loads(response.read().decode("utf-8"))
        if not result.get("ok"):
            log.warning("Telegram %s: %s", method, result)
        return result
    except Exception:
        log.exception("Falha na chamada Telegram %s", method)
        raise


def send(chat_id, text, reply_markup=None):
    payload = {"chat_id": chat_id, "text": text, "disable_web_page_preview": True}
    if reply_markup:
        payload["reply_markup"] = reply_markup
    return tg("sendMessage", payload)


def answer_callback(callback_id, text=""):
    try:
        tg("answerCallbackQuery", {"callback_query_id": callback_id, "text": text})
    except Exception:
        log.exception("Falha ao responder callback")


def deriv_request(payload, timeout=25):
    global request_id
    with deriv_lock:
        request_id += 1
        rid = request_id
        ws = None
        try:
            ws = create_connection(DERIV_WS_URL, timeout=timeout,
                                   enable_multithread=False)
            body = dict(payload)
            body["req_id"] = rid
            ws.send(json.dumps(body))
            deadline = time.time() + timeout
            while time.time() < deadline:
                ws.settimeout(max(1, deadline - time.time()))
                msg = json.loads(ws.recv())
                if msg.get("req_id") == rid:
                    if msg.get("error"):
                        raise RuntimeError(msg["error"].get("message", "Erro Deriv"))
                    return msg
            raise TimeoutError("A Deriv não respondeu dentro do prazo.")
        finally:
            if ws:
                try:
                    ws.close()
                except Exception:
                    pass


def symbols():
    result = deriv_request({"active_symbols": "brief", "product_type": "basic"})
    rows = result.get("active_symbols", [])
    terms = ("synthetic", "volatility", "boom", "crash", "step", "jump", "drift", "index")
    out = []
    for row in rows:
        symbol = row.get("symbol", "")
        name = row.get("display_name", symbol)
        market = (symbol + " " + name).lower()
        if any(term in market for term in terms):
            out.append({"symbol": symbol, "name": name})
    return sorted(out, key=lambda x: x["name"].lower())


def _lock_for(key):
    with key_locks_guard:
        if key not in key_locks:
            key_locks[key] = threading.Lock()
        return key_locks[key]


def get_candle_data(symbol, timeframe):
    if timeframe not in TIMEFRAMES:
        raise ValueError("Timeframe inválido.")
    key = (symbol, timeframe)
    now = time.time()
    with cache_lock:
        item = cache.get(key)
        if item and now - item[0] < CACHE_TTL[timeframe]:
            cache.move_to_end(key)
            return item[1]
    with _lock_for(key):
        now = time.time()
        with cache_lock:
            item = cache.get(key)
            if item and now - item[0] < CACHE_TTL[timeframe]:
                return item[1]
        granularity = TIMEFRAMES[timeframe]
        last_error = None
        for attempt in range(3):
            try:
                result = deriv_request({
                    "ticks_history": symbol, "count": 150, "end": "latest",
                    "style": "candles", "granularity": granularity
                })
                candles = result.get("candles", [])
                parsed = []
                for c in candles:
                    try:
                        candle = {"epoch": int(c["epoch"]), "open": float(c["open"]),
                                  "high": float(c["high"]), "low": float(c["low"]),
                                  "close": float(c["close"])}
                        if (all(math.isfinite(candle[k]) for k in
                                ("open", "high", "low", "close")) and
                            candle["high"] >= max(candle["open"], candle["close"]) and
                            candle["low"] <= min(candle["open"], candle["close"]) and
                            candle["high"] >= candle["low"]):
                            parsed.append(candle)
                    except (KeyError, TypeError, ValueError):
                        continue
                parsed.sort(key=lambda x: x["epoch"])
                # Exclude the currently forming candle.
                if len(parsed) > 1:
                    parsed = parsed[:-1]
                if len(parsed) < MIN_CANDLES:
                    raise RuntimeError(f"Poucas velas válidas: {len(parsed)}.")
                with cache_lock:
                    cache[key] = (time.time(), parsed)
                    cache.move_to_end(key)
                    while len(cache) > 100:
                        cache.popitem(last=False)
                return parsed
            except Exception as exc:
                last_error = exc
                if attempt < 2:
                    time.sleep(1.0 + attempt)
        raise RuntimeError(f"Falha ao obter velas de {symbol} {timeframe}: {last_error}")


def ema(values, period):
    if len(values) < period:
        return None
    k = 2 / (period + 1)
    value = sum(values[:period]) / period
    for price in values[period:]:
        value = price * k + value * (1 - k)
    return value


def ema_series(values, period):
    if len(values) < period:
        return []
    k = 2 / (period + 1)
    value = sum(values[:period]) / period
    out = [None] * (period - 1) + [value]
    for price in values[period:]:
        value = price * k + value * (1 - k)
        out.append(value)
    return out


def rsi(values, period=14):
    if len(values) < period + 1:
        return None
    changes = [values[i] - values[i-1] for i in range(1, len(values))]
    gains = [max(x, 0) for x in changes]
    losses = [max(-x, 0) for x in changes]
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(changes)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def macd(values):
    fast, slow = ema_series(values, 12), ema_series(values, 26)
    line = [None if a is None or b is None else a-b for a,b in zip(fast, slow)]
    valid = [x for x in line if x is not None]
    if len(valid) < 9:
        return None, None
    signal = ema(valid, 9)
    return valid[-1], valid[-1] - signal if signal is not None else None


def adx(candles, period=14):
    if len(candles) < period * 2 + 1:
        return None, None, None
    tr, plus_dm, minus_dm = [], [], []
    for i in range(1, len(candles)):
        p, c = candles[i-1], candles[i]
        tr.append(max(c["high"]-c["low"], abs(c["high"]-p["close"]),
                      abs(c["low"]-p["close"])))
        up, down = c["high"]-p["high"], p["low"]-c["low"]
        plus_dm.append(up if up > down and up > 0 else 0)
        minus_dm.append(down if down > up and down > 0 else 0)
    atr, plus, minus = sum(tr[:period]), sum(plus_dm[:period]), sum(minus_dm[:period])
    dxs = []
    for i in range(period, len(tr)):
        if i > period:
            atr = atr - atr/period + tr[i]
            plus = plus - plus/period + plus_dm[i]
            minus = minus - minus/period + minus_dm[i]
        pdi = 100 * plus / atr if atr else 0
        mdi = 100 * minus / atr if atr else 0
        dxs.append(100*abs(pdi-mdi)/(pdi+mdi) if pdi+mdi else 0)
    if not dxs:
        return None, None, None
    return sum(dxs[-period:])/min(period,len(dxs)), pdi, mdi


def _confirmed_pivots(candles, left=2, right=2, lookback=80):
    start = max(left, len(candles) - lookback)
    highs, lows = [], []
    for i in range(start, len(candles)-right):
        h, l = candles[i]["high"], candles[i]["low"]
        if all(h > candles[j]["high"] for j in range(i-left, i)) and \
           all(h >= candles[j]["high"] for j in range(i+1, i+right+1)):
            highs.append((i, h))
        if all(l < candles[j]["low"] for j in range(i-left, i)) and \
           all(l <= candles[j]["low"] for j in range(i+1, i+right+1)):
            lows.append((i, l))
    return highs, lows


def market_structure(candles):
    highs, lows = _confirmed_pivots(candles)
    if len(highs) < 2 or len(lows) < 2:
        return "MISTA", 0
    hh, hl = highs[-1][1] > highs[-2][1], lows[-1][1] > lows[-2][1]
    lh, ll = highs[-1][1] < highs[-2][1], lows[-1][1] < lows[-2][1]
    if hh and hl:
        return "ALTA (HH + HL)", 1
    if lh and ll:
        return "BAIXA (LH + LL)", -1
    return "MISTA / LATERAL", 0


def detect_fvg(candles):
    found = []
    # Three-candle imbalance, using only closed candles.
    for i in range(max(2, len(candles)-25), len(candles)):
        a, c = candles[i-2], candles[i]
        if c["low"] > a["high"]:
            found.append(("bullish", a["high"], c["low"], i))
        elif c["high"] < a["low"]:
            found.append(("bearish", c["high"], a["low"], i))
    return found[-1] if found else None


def candle_pattern(candles):
    if len(candles) < 3:
        return "Nenhum padrão claro", 0
    a, b = candles[-2], candles[-1]
    body = abs(b["close"]-b["open"])
    rng = max(b["high"]-b["low"], 1e-12)
    upper = b["high"]-max(b["open"],b["close"])
    lower = min(b["open"],b["close"])-b["low"]
    if body/rng < .1:
        return "Doji", 0
    if lower > body*2 and upper < body:
        return "Hammer", 1 if b["close"] > b["open"] else 0
    if upper > body*2 and lower < body:
        return "Shooting Star", -1 if b["close"] < b["open"] else 0
    if a["close"] < a["open"] and b["close"] > b["open"] and \
       b["open"] <= a["close"] and b["close"] >= a["open"]:
        return "Bullish Engulfing", 1
    if a["close"] > a["open"] and b["close"] < b["open"] and \
       b["open"] >= a["close"] and b["close"] <= a["open"]:
        return "Bearish Engulfing", -1
    return "Nenhum padrão claro", 0


def analyse_smart_money(candles):
    highs, lows = _confirmed_pivots(candles, 2, 2, 80)
    last = candles[-1]
    result = {"bsl": None, "ssl": None, "sweep": None, "structure_event": "Sem BOS/CHoCH",
              "order_block": None, "zone": "Indefinida", "bias": 0, "score": 0,
              "notes": []}
    if len(highs) >= 2:
        result["bsl"] = highs[-1][1]
    if len(lows) >= 2:
        result["ssl"] = lows[-1][1]

    # Equal highs/lows approximated by recent pivot clusters.
    ranges = [c["high"]-c["low"] for c in candles[-30:]]
    tolerance = max((sum(ranges)/len(ranges))*0.12, abs(last["close"])*0.00015)
    recent_highs = [v for _,v in highs[-6:]]
    recent_lows = [v for _,v in lows[-6:]]
    pool_high = None
    pool_low = None
    for val in reversed(recent_highs):
        cluster = [x for x in recent_highs if abs(x-val) <= tolerance]
        if len(cluster) >= 2:
            pool_high = sum(cluster)/len(cluster); break
    for val in reversed(recent_lows):
        cluster = [x for x in recent_lows if abs(x-val) <= tolerance]
        if len(cluster) >= 2:
            pool_low = sum(cluster)/len(cluster); break
    if pool_high is not None:
        result["bsl"] = pool_high
    if pool_low is not None:
        result["ssl"] = pool_low

    for sweep_candle in reversed(candles[-3:]):
        if result["bsl"] is not None and sweep_candle["high"] > result["bsl"]+tolerance*0.05 and sweep_candle["close"] < result["bsl"]:
            result["sweep"] = "BSL sweep — possível varrimento de liquidez compradora"
            result["score"] -= 2
            result["notes"].append("Rejeição acima da liquidez dos máximos.")
            break
        if result["ssl"] is not None and sweep_candle["low"] < result["ssl"]-tolerance*0.05 and sweep_candle["close"] > result["ssl"]:
            result["sweep"] = "SSL sweep — possível varrimento de liquidez vendedora"
            result["score"] += 2
            result["notes"].append("Rejeição abaixo da liquidez dos mínimos.")
            break

    structure, bias = market_structure(candles)
    result["bias"] = bias
    prev_bias = market_structure(candles[:-1])[1] if len(candles) > 65 else 0
    if highs and last["close"] > highs[-1][1]:
        result["structure_event"] = "BOS bullish" if bias >= 0 else "CHoCH bullish"
        result["score"] += 2
    elif lows and last["close"] < lows[-1][1]:
        result["structure_event"] = "BOS bearish" if bias <= 0 else "CHoCH bearish"
        result["score"] -= 2

    # Latest opposite candle before a strong displacement: heuristic order block.
    for i in range(len(candles)-2, max(2, len(candles)-12), -1):
        base = candles[i]
        move = candles[i+1]
        avg_range = sum(x["high"]-x["low"] for x in candles[max(0,i-15):i+1]) / \
                    max(1, len(candles[max(0,i-15):i+1]))
        displacement = abs(move["close"]-move["open"]) > avg_range*1.35
        if displacement and base["close"] < base["open"] and move["close"] > move["open"]:
            result["order_block"] = f"OB bullish: {base['low']:.5f}–{base['high']:.5f}"
            break
        if displacement and base["close"] > base["open"] and move["close"] < move["open"]:
            result["order_block"] = f"OB bearish: {base['low']:.5f}–{base['high']:.5f}"
            break

    if len(highs) and len(lows):
        swing_high, swing_low = highs[-1][1], lows[-1][1]
        if swing_high > swing_low:
            midpoint = (swing_high+swing_low)/2
            result["zone"] = "Discount" if last["close"] < midpoint else "Premium"
            if result["zone"] == "Discount":
                result["score"] += 1
            else:
                result["score"] -= 1
    if not result["sweep"]:
        result["notes"].append("Sem sweep recente confirmado.")
    return result


def evaluate_snapshot(candles):
    closes = [c["close"] for c in candles]
    price = closes[-1]
    e9, e21, e50 = ema(closes,9), ema(closes,21), ema(closes,50)
    rv = rsi(closes)
    ml, mh = macd(closes)
    av, pdi, mdi = adx(candles)
    structure, struct_bias = market_structure(candles)
    pattern, pattern_bias = candle_pattern(candles)
    smc = analyse_smart_money(candles)
    score = 0
    if e9 and e21:
        score += 2 if e9 > e21 else -2
    if rv is not None:
        score += 1 if rv > 54 else (-1 if rv < 46 else 0)
    if mh is not None:
        score += 1 if mh > 0 else (-1 if mh < 0 else 0)
    if pdi is not None and mdi is not None and av is not None and av >= 18:
        score += 1 if pdi > mdi else -1
    if e50:
        score += 1 if price > e50 else -1
    score += struct_bias
    score += pattern_bias
    fvg = detect_fvg(candles)
    if fvg:
        score += 1 if fvg[0] == "bullish" else -1
    score += smc["score"]

    last = candles[-1]
    avg_range = sum(c["high"]-c["low"] for c in candles[-20:])/20
    shock = (last["high"]-last["low"]) > avg_range*3.5
    bullish_conflict = pattern_bias > 0 and score < 0
    bearish_conflict = pattern_bias < 0 and score > 0
    if shock or bullish_conflict or bearish_conflict:
        direction = "WAIT"
    elif score >= 6:
        direction = "RISE"
    elif score <= -6:
        direction = "FALL"
    else:
        direction = "WAIT"

    confidence_points = 0
    if abs(score) >= 9: confidence_points += 2
    elif abs(score) >= 6: confidence_points += 1
    if av is not None and av >= 25: confidence_points += 2
    elif av is not None and av >= 18: confidence_points += 1
    if e9 and e21 and e50:
        aligned = (e9 > e21 > e50) if direction == "RISE" else (e9 < e21 < e50) if direction == "FALL" else False
        if aligned: confidence_points += 2
    if direction == "RISE" and smc["score"] >= 2: confidence_points += 2
    elif direction == "FALL" and smc["score"] <= -2: confidence_points += 2
    if fvg and ((direction == "RISE" and fvg[0] == "bullish") or (direction == "FALL" and fvg[0] == "bearish")):
        confidence_points += 1
    if shock: confidence_points = 0
    confidence = "SEM CONFIRMAÇÃO" if direction == "WAIT" else ("ALTA" if confidence_points >= 6 else ("MÉDIA" if confidence_points >= 3 else "BAIXA"))
    if direction != "WAIT" and av is not None and av < 15:
        confidence = "BAIXA"

    return {"direction":direction, "confidence":confidence, "confidence_points":confidence_points,
            "bullish_conflict":bullish_conflict, "bearish_conflict":bearish_conflict,
            "score":score, "price":price, "ema9":e9,
            "ema21":e21, "ema50":e50, "rsi":rv, "macd_hist":mh, "adx":av,
            "pdi":pdi, "mdi":mdi, "structure":structure, "pattern":pattern,
            "fvg":fvg, "smc":smc, "shock":shock}


def fmt(value, digits=2):
    return "—" if value is None else f"{value:.{digits}f}"


def analyse(symbol, timeframe):
    candles = get_candle_data(symbol, timeframe)
    snap = evaluate_snapshot(candles)
    smc = snap["smc"]
    fvg_text = "Nenhum FVG recente"
    if snap["fvg"]:
        fvg_text = f"{snap['fvg'][0]} {snap['fvg'][1]:.5f}–{snap['fvg'][2]:.5f}"
    lines = [
        f"📊 MACUMU AI TRADER — {symbol} {timeframe}",
        f"🧭 DECISÃO: {snap['direction']}  |  Confiança: {snap.get('confidence','—')}  |  Pontuação: {snap['score']}",
        f"Preço: {snap['price']:.5f}",
        f"EMA 9/21/50: {fmt(snap['ema9'],5)} / {fmt(snap['ema21'],5)} / {fmt(snap['ema50'],5)}",
        f"RSI: {fmt(snap['rsi'])} | ADX: {fmt(snap['adx'])}",
        f"MACD hist.: {fmt(snap['macd_hist'],5)}",
        f"Estrutura: {snap['structure']}",
        f"Padrão: {snap['pattern']}",
        f"FVG: {fvg_text}",
        "",
        "🧠 SMART MONEY (heurístico)",
        f"Liquidez BSL: {fmt(smc['bsl'],5)} | SSL: {fmt(smc['ssl'],5)}",
        f"Qualidade dos níveis: {smc.get('liquidity_quality','não avaliada')}",
        f"Sweep: {smc['sweep'] or 'Não identificado'}",
        f"Estrutura: {smc['structure_event']}",
        f"Order Block: {smc['order_block'] or 'Não identificado'}",
        f"Zona: {smc['zone']}",
    ]
    if snap.get("bullish_conflict") or snap.get("bearish_conflict"):
        lines.append("⚠️ Divergência: padrão da vela contradiz a direção calculada.")
    if snap["shock"]:
        lines.append("⚠️ Vela anormal: decisão bloqueada para WAIT.")
    lines += ["", "Nota: sinal técnico probabilístico, não garantia de resultado."]
    return "\n".join(lines), snap


def analyse_multi_timeframe(symbol):
    results = {}
    weights = {"H1":.30,"M30":.25,"M15":.20,"M5":.15,"M1":.10}
    for tf in ("H1","M30","M15","M5","M1"):
        try:
            results[tf] = evaluate_snapshot(get_candle_data(symbol,tf))
        except Exception as exc:
            log.warning("MTF %s %s: %s", symbol, tf, exc)
        time.sleep(MULTI_REQUEST_PAUSE)
    coverage = sum(weights[x] for x in results)
    weighted = sum(weights[x]*results[x]["score"] for x in results)
    # Strong opposing higher-timeframe signal blocks a lower-timeframe call.
    htf = [results[x]["direction"] for x in ("H1","M30") if x in results]
    contradiction = ("RISE" in htf and "FALL" in htf) or \
                    (htf.count("RISE") and results.get("M15",{}).get("direction") == "FALL") or \
                    (htf.count("FALL") and results.get("M15",{}).get("direction") == "RISE")
    if coverage < .60 or contradiction:
        decision = "WAIT"
    elif weighted >= 4.5:
        decision = "RISE"
    elif weighted <= -4.5:
        decision = "FALL"
    else:
        decision = "WAIT"
    lines = [f"🧭 ANÁLISE MULTI-TIMEFRAME — {symbol}",
             f"Decisão agregada: {decision} | Score ponderado: {weighted:.2f}",
             f"Cobertura: {coverage:.0%}"]
    for tf in ("H1","M30","M15","M5","M1"):
        if tf in results:
            r=results[tf]
            lines.append(f"{tf}: {r['direction']} | score {r['score']} | RSI {fmt(r['rsi'])}")
        else:
            lines.append(f"{tf}: sem dados")
    if contradiction:
        lines.append("⚠️ Contradição entre timeframes superiores: sinal bloqueado.")
    lines.append("Nota: confluência técnica não garante lucro.")
    return "\n".join(lines)


def main_keyboard():
    return {"keyboard":[
        [{"text":"📊 OBTER SINAL"},{"text":"🧭 MULTI-TIMEFRAME"}],
        [{"text":"📈 VER MERCADOS"},{"text":"ℹ️ AJUDA"}]
    ],"resize_keyboard":True}


def market_keyboard(items, page=0):
    start=page*PAGE_SIZE
    rows=[]
    for item in items[start:start+PAGE_SIZE]:
        rows.append([{"text":item["name"],"callback_data":f"sym:{item['symbol']}"}])
    nav=[]
    if page>0: nav.append({"text":"⬅️","callback_data":f"page:{page-1}"})
    if start+PAGE_SIZE<len(items): nav.append({"text":"➡️","callback_data":f"page:{page+1}"})
    if nav: rows.append(nav)
    rows.append([{"text":"🏠 Menu","callback_data":"home"}])
    return {"inline_keyboard":rows}


def show_markets(chat_id, page=0):
    items=symbols()
    if not items:
        send(chat_id,"Não encontrei mercados sintéticos disponíveis.")
        return
    send(chat_id,"📈 Escolha um mercado:",{"inline_keyboard":market_keyboard(items,page)["inline_keyboard"]})


def show_timeframes(chat_id, symbol, multi=False):
    if multi:
        send(chat_id,f"🧭 A preparar análise multi-timeframe de {symbol}…")
        try: send(chat_id,analyse_multi_timeframe(symbol),main_keyboard())
        except Exception as exc: send(chat_id,f"Erro na análise: {exc}",main_keyboard())
        return
    rows=[[{"text":tf,"callback_data":f"analyse:{symbol}:{tf}"} for tf in ("M1","M5")],
          [{"text":tf,"callback_data":f"analyse:{symbol}:{tf}"} for tf in ("M15","M30")],
          [{"text":"H1","callback_data":f"analyse:{symbol}:H1"}],
          [{"text":"🧭 Todos os timeframes","callback_data":f"multi:{symbol}"}]]
    send(chat_id,f"Escolha o timeframe para {symbol}:",{"inline_keyboard":rows})


def handle_message(message):
    chat_id=message["chat"]["id"]
    text_in=(message.get("text") or "").strip()
    lower=text_in.lower()
    if lower in ("/start","/help","/ajuda","ℹ️ ajuda"):
        send(chat_id,"🤖 MACUMU AI TRADER\n\nAnalisa índices sintéticos Deriv com indicadores técnicos e conceitos Smart Money.\n\nUse 📈 VER MERCADOS para escolher um índice, depois selecione o timeframe. Também pode usar /sinal R_100 M5 ou /multi R_100.\n\nOs sinais são probabilísticos e não garantem lucro.",main_keyboard())
    elif lower in ("📈 ver mercados","/markets","/mercados"):
        show_markets(chat_id)
    elif lower in ("📊 obter sinal","/sinal","/signal"):
        send(chat_id,"Envie /sinal SYMBOL TIMEFRAME. Exemplo: /sinal R_100 M5",main_keyboard())
    elif lower in ("🧭 multi-timeframe","/multi"):
        send(chat_id,"Envie /multi SYMBOL. Exemplo: /multi R_100",main_keyboard())
    elif lower.startswith("/sinal "):
        parts=text_in.split()
        if len(parts)<3 or parts[2].upper() not in TIMEFRAMES:
            send(chat_id,"Formato: /sinal R_100 M5 (timeframes: M1, M5, M15, M30, H1)")
            return
        symbol,tf=parts[1].upper(),parts[2].upper()
        send(chat_id,f"⏳ A analisar {symbol} {tf}. Aguarde…")
        try: send(chat_id,analyse(symbol,tf)[0],main_keyboard())
        except Exception as exc: send(chat_id,f"Não foi possível analisar: {exc}",main_keyboard())
    elif lower.startswith("/multi "):
        symbol=text_in.split()[1].upper()
        send(chat_id,f"⏳ A analisar {symbol} em vários timeframes…")
        try: send(chat_id,analyse_multi_timeframe(symbol),main_keyboard())
        except Exception as exc: send(chat_id,f"Não foi possível analisar: {exc}",main_keyboard())
    elif lower.startswith("/diagnostico "):
        parts=text_in.split()
        if len(parts)<3 or parts[2].upper() not in TIMEFRAMES:
            send(chat_id,"Formato: /diagnostico R_100 M15")
        else:
            try:
                c=get_candle_data(parts[1].upper(),parts[2].upper())
                send(chat_id,f"Diagnóstico {parts[1].upper()} {parts[2].upper()}: {len(c)} velas fechadas.\nÚltimo fecho: {c[-1]['close']:.5f}\nÚltima vela UTC: {datetime.fromtimestamp(c[-1]['epoch'],timezone.utc).isoformat()}")
            except Exception as exc: send(chat_id,f"Diagnóstico falhou: {exc}")
    else:
        send(chat_id,"Não reconheci o comando. Use /ajuda.",main_keyboard())


def handle_callback(callback):
    data=callback.get("data","")
    chat_id=callback["message"]["chat"]["id"]
    callback_id=callback["id"]
    answer_callback(callback_id)
    if data=="home":
        send(chat_id,"Menu principal:",main_keyboard())
    elif data.startswith("page:"):
        show_markets(chat_id,int(data.split(":")[1]))
    elif data.startswith("sym:"):
        show_timeframes(chat_id,data.split(":",1)[1])
    elif data.startswith("analyse:"):
        _,symbol,tf=data.split(":")
        send(chat_id,f"⏳ A analisar {symbol} {tf}…")
        try: send(chat_id,analyse(symbol,tf)[0],main_keyboard())
        except Exception as exc: send(chat_id,f"Erro: {exc}",main_keyboard())
    elif data.startswith("multi:"):
        show_timeframes(chat_id,data.split(":",1)[1],True)


def remember_update(update_id):
    with seen_lock:
        if update_id in seen_updates:
            return False
        seen_updates[update_id]=time.time()
        while len(seen_updates)>DEDUP_SIZE:
            seen_updates.popitem(last=False)
        return True


def process_update(update):
    try:
        if "message" in update:
            handle_message(update["message"])
        elif "callback_query" in update:
            handle_callback(update["callback_query"])
    except Exception:
        log.exception("Erro ao processar update Telegram")


def worker():
    log.info("Worker de actualizações iniciado")
    while True:
        item=update_queue.get()
        try: process_update(item)
        finally: update_queue.task_done()


def start_worker():
    global worker_started
    with worker_guard:
        if not worker_started:
            threading.Thread(target=worker,daemon=True,name="telegram-updates").start()
            worker_started=True


def register_webhook():
    global webhook_registered
    if not TELEGRAM_BOT_TOKEN or not RENDER_EXTERNAL_URL:
        return
    with webhook_guard:
        if webhook_registered: return
        payload={"url":f"{RENDER_EXTERNAL_URL}/telegram-webhook"}
        if TELEGRAM_WEBHOOK_SECRET:
            payload["secret_token"]=TELEGRAM_WEBHOOK_SECRET
        try:
            tg("setWebhook",payload)
            webhook_registered=True
            log.info("Webhook Telegram registado.")
        except Exception:
            log.exception("Não foi possível registar webhook")


@app.before_request
def runtime():
    start_worker()
    register_webhook()


@app.route("/",methods=["GET"])
def home():
    return "MACUMU AI TRADER online",200


@app.route("/health",methods=["GET"])
def health():
    return jsonify({"status":"ok","worker_started":worker_started,
                    "queue_size":update_queue.qsize(),
                    "webhook_registered":webhook_registered}),200


@app.route("/telegram-webhook",methods=["POST"])
def telegram_webhook():
    if TELEGRAM_WEBHOOK_SECRET:
        supplied=request.headers.get("X-Telegram-Bot-Api-Secret-Token","")
        if supplied!=TELEGRAM_WEBHOOK_SECRET:
            return jsonify({"ok":False,"error":"unauthorized"}),403
    update=request.get_json(silent=True) or {}
    uid=update.get("update_id")
    if uid is not None and not remember_update(uid):
        return jsonify({"ok":True,"duplicate":True}),200
    try:
        update_queue.put_nowait(update)
    except queue.Full:
        log.error("Fila cheia; update %s rejeitado",uid)
        return jsonify({"ok":False,"error":"queue_full"}),503
    return jsonify({"ok":True}),200


if __name__=="__main__":
    start_worker()
    app.run(host="0.0.0.0",port=int(os.getenv("PORT","10000")))
