import os, json, time, math, logging, urllib.request, threading
from datetime import datetime, timezone
from flask import Flask, request, jsonify
from websocket import create_connection

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
SECRET = os.getenv("TELEGRAM_WEBHOOK_SECRET", "").strip()
PUBLIC = os.getenv("RENDER_EXTERNAL_URL", "").strip()
WS = "wss://api.derivws.com/trading/v1/options/ws/public"
TIMEFRAMES = ("M1", "M5", "M15", "M30", "H1")
PAGE_SIZE = 8
GRANULARITIES = {"M1": 60, "M5": 300, "M15": 900, "M30": 1800, "H1": 3600}

# Evita pedidos simultâneos e reutiliza temporariamente velas recentes.
DERIV_REQUEST_LOCK = threading.Lock()
CANDLE_CACHE = {}
CANDLE_CACHE_LOCK = threading.Lock()
CACHE_TTL = {"M1": 20, "M5": 30, "M15": 45, "M30": 60, "H1": 60}
MULTI_REQUEST_PAUSE = 1.5


def tg(method, data=None):
    if not TOKEN:
        raise RuntimeError("TELEGRAM_BOT_TOKEN não configurado.")
    req = urllib.request.Request(f"https://api.telegram.org/bot{TOKEN}/{method}",
        data=json.dumps(data or {}).encode(), headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as response:
        result = json.loads(response.read().decode())
    if not result.get("ok"):
        raise RuntimeError("Erro devolvido pela API do Telegram.")
    return result


def send(chat_id, message, keyboard=None):
    payload = {"chat_id": chat_id, "text": message}
    if keyboard:
        payload["reply_markup"] = {"inline_keyboard": keyboard}
    tg("sendMessage", payload)


def answer_callback(callback_id):
    try:
        tg("answerCallbackQuery", {"callback_query_id": callback_id})
    except Exception:
        logging.exception("Falha ao responder ao botão.")


def deriv(data):
    # Uma ligação de cada vez reduz picos de pedidos ao endpoint público.
    with DERIV_REQUEST_LOCK:
        deadline = time.monotonic() + 25
        ws = create_connection(WS, timeout=25)
        try:
            ws.send(json.dumps(data))
            while time.monotonic() < deadline:
                ws.settimeout(max(1, deadline - time.monotonic()))
                try:
                    result = json.loads(ws.recv())
                except Exception as exc:
                    raise RuntimeError("Tempo esgotado na consulta à Deriv.") from exc
                if result.get("error"):
                    raise RuntimeError(result["error"].get("message", "Erro da Deriv"))
                if result.get("req_id") == data.get("req_id"):
                    return result
            raise RuntimeError("A Deriv não respondeu a tempo.")
        finally:
            try: ws.close()
            except Exception: pass


def symbols():
    response = deriv({"active_symbols": "brief", "req_id": 101})
    found = []
    for item in response.get("active_symbols") or []:
        code = item.get("underlying_symbol") or item.get("symbol")
        name = item.get("underlying_symbol_name") or item.get("display_name") or code
        fields = " ".join(str(item.get(k) or "") for k in ("market", "subgroup", "submarket", "display_name")).lower()
        if code and any(w in fields for w in ("synthetic", "volatility", "boom", "crash", "step", "jump", "drift", "index")):
            found.append((str(code), str(name)))
    return sorted(dict(found).items(), key=lambda x: x[1].lower())


def get_candle_data(symbol, timeframe, force_refresh=False):
    if timeframe not in GRANULARITIES:
        raise ValueError("Temporalidade inválida.")
    cache_key = (symbol, timeframe)
    now_mono = time.monotonic()
    if not force_refresh:
        with CANDLE_CACHE_LOCK:
            cached = CANDLE_CACHE.get(cache_key)
            if cached and now_mono - cached["stored"] <= CACHE_TTL[timeframe]:
                # Devolve cópias para evitar alterações acidentais ao cache.
                return [dict(c) for c in cached["candles"]], dict(cached["stats"])

    gran = GRANULARITIES[timeframe]
    request_data = {"ticks_history": symbol, "count": 150, "end": "latest",
                    "style": "candles", "granularity": gran, "req_id": 102}
    response = None
    for attempt in range(3):
        try:
            response = deriv(request_data)
            break
        except RuntimeError as exc:
            message = str(exc).lower()
            limited = "rate limit" in message or "too many" in message or "429" in message
            if not limited or attempt == 2:
                raise
            wait_seconds = 3 * (attempt + 1)
            logging.warning("Limite da Deriv em %s/%s; nova tentativa em %ss.", timeframe, symbol, wait_seconds)
            time.sleep(wait_seconds)

    raw, now = response.get("candles") or [], int(time.time())
    valid, seen = [], set()
    invalid = duplicates = open_count = 0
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
             "invalid": invalid, "duplicates": duplicates, "granularity": gran}
    with CANDLE_CACHE_LOCK:
        CANDLE_CACHE[cache_key] = {"stored": time.monotonic(),
                                   "candles": [dict(c) for c in valid], "stats": dict(stats)}
    return valid, stats


def ema(values, period):
    if len(values) < period: raise ValueError(f"Histórico insuficiente para EMA{period}.")
    alpha, result = 2 / (period + 1), sum(values[:period]) / period
    for value in values[period:]: result = alpha * value + (1 - alpha) * result
    return result


def ema_series(values, period):
    if len(values) < period: raise ValueError(f"Histórico insuficiente para EMA{period}.")
    alpha, result = 2 / (period + 1), sum(values[:period]) / period
    output = [None] * (period - 1) + [result]
    for value in values[period:]:
        result = alpha * value + (1 - alpha) * result
        output.append(result)
    return output


def rsi_wilder(values, period=14):
    if len(values) <= period: raise ValueError("Histórico insuficiente para RSI.")
    changes = [values[i] - values[i-1] for i in range(1, len(values))]
    gain = sum(max(x, 0) for x in changes[:period]) / period
    loss = sum(max(-x, 0) for x in changes[:period]) / period
    for x in changes[period:]:
        gain = (gain * (period-1) + max(x, 0)) / period
        loss = (loss * (period-1) + max(-x, 0)) / period
    if loss == 0: return 100.0 if gain > 0 else 50.0
    return 100 - 100 / (1 + gain / loss)


def macd(values, fast=12, slow=26, signal_period=9):
    """MACD: EMA12 menos EMA26; sinal EMA9 do MACD."""
    if len(values) < slow + signal_period: raise ValueError("Histórico insuficiente para MACD.")
    fast_line, slow_line = ema_series(values, fast), ema_series(values, slow)
    line = [f-s if f is not None and s is not None else None for f, s in zip(fast_line, slow_line)]
    valid = [v for v in line if v is not None]
    signal = ema_series(valid, signal_period)[-1]
    value = valid[-1]
    return value, signal, value-signal


def adx(candles, period=14):
    """ADX de Wilder e linhas +DI/-DI calculados a partir de OHLC."""
    if len(candles) < 2*period + 1: raise ValueError("Histórico insuficiente para ADX.")
    trs, plus, minus = [], [], []
    for i in range(1, len(candles)):
        cur, prev = candles[i], candles[i-1]
        up, down = cur["high"]-prev["high"], prev["low"]-cur["low"]
        plus.append(up if up > down and up > 0 else 0.0)
        minus.append(down if down > up and down > 0 else 0.0)
        trs.append(max(cur["high"]-cur["low"], abs(cur["high"]-prev["close"]), abs(cur["low"]-prev["close"])))
    tr, p, m = sum(trs[:period]), sum(plus[:period]), sum(minus[:period])
    dx = []
    def di_values(t, pdm, mdm):
        return (100*pdm/t, 100*mdm/t) if t > 0 else (0.0, 0.0)
    pdi, mdi = di_values(tr, p, m)
    dx.append(100*abs(pdi-mdi)/(pdi+mdi) if pdi+mdi else 0.0)
    for i in range(period, len(trs)):
        tr = tr - tr/period + trs[i]
        p = p - p/period + plus[i]
        m = m - m/period + minus[i]
        pdi, mdi = di_values(tr, p, m)
        dx.append(100*abs(pdi-mdi)/(pdi+mdi) if pdi+mdi else 0.0)
    if len(dx) < period: raise ValueError("Histórico insuficiente para suavizar ADX.")
    value = sum(dx[:period])/period
    for x in dx[period:]: value = (value*(period-1)+x)/period
    return value, pdi, mdi


def parts(c):
    body = abs(c["close"]-c["open"])
    span = c["high"]-c["low"]
    upper = c["high"]-max(c["open"], c["close"])
    lower = min(c["open"], c["close"])-c["low"]
    return body, span, upper, lower


def detect_patterns(cs):
    """Dez padrões heurísticos. A identificação não é confirmação nem sinal."""
    out = []
    if not cs: return out
    x = cs[-1]
    body, span, upper, lower = parts(x)
    if span <= 0: return out
    safe = max(body, span*0.01)
    body_low, body_high = min(x["open"], x["close"]), max(x["open"], x["close"])
    pos, ratio = (body_low-x["low"])/span, body/span
    if ratio <= 0.10: out.append(("Doji", "NEUTRO", "Corpo muito pequeno face à amplitude."))
    prior_closes = [c["close"] for c in cs[-4:-1]]
    prior_downtrend = len(prior_closes) == 3 and prior_closes[0] > prior_closes[1] > prior_closes[2]
    prior_uptrend = len(prior_closes) == 3 and prior_closes[0] < prior_closes[1] < prior_closes[2]
    if lower >= 2*safe and upper <= max(0.35*safe, span*0.05) and pos >= 0.55 and prior_downtrend:
        out.append(("Hammer (martelo)", "POTENCIAL ALTA", "Sombra inferior longa após movimento descendente; requer confirmação."))
    if upper >= 2*safe and lower <= max(0.35*safe, span*0.05) and pos <= 0.35 and prior_uptrend:
        out.append(("Shooting Star", "POTENCIAL BAIXA", "Sombra superior longa após movimento ascendente; requer confirmação."))
    if upper >= 2*safe and lower <= max(0.35*safe, span*0.05) and pos <= 0.35 and prior_downtrend:
        out.append(("Inverted Hammer", "POTENCIAL ALTA", "Sombra superior longa após movimento descendente; requer confirmação."))
    if len(cs) >= 2:
        p = cs[-2]
        p_bear, p_bull = p["close"] < p["open"], p["close"] > p["open"]
        x_bull, x_bear = x["close"] > x["open"], x["close"] < x["open"]
        p_low, p_high = min(p["open"], p["close"]), max(p["open"], p["close"])
        # Corpo actual tem de envolver integralmente o corpo anterior.
        if p_bear and x_bull and body_low <= p_low and body_high >= p_high:
            out.append(("Bullish Engulfing", "POTENCIAL ALTA", "Corpo de alta envolve completamente o corpo anterior de baixa."))
        if p_bull and x_bear and body_low <= p_low and body_high >= p_high:
            out.append(("Bearish Engulfing", "POTENCIAL BAIXA", "Corpo de baixa envolve completamente o corpo anterior de alta."))
    if len(cs) >= 3:
        a, b, c = cs[-3:]
        ab, ar, _, _ = parts(a); bb, br, _, _ = parts(b); cb, cr, _, _ = parts(c)
        small = br > 0 and bb/br <= 0.30
        first_strong = ar > 0 and ab/ar >= 0.45
        last_strong = cr > 0 and cb/cr >= 0.40
        midpoint = (a["open"]+a["close"])/2
        if a["close"] < a["open"] and small and first_strong and c["close"] > c["open"] and c["close"] > midpoint and last_strong:
            out.append(("Morning Star", "POTENCIAL ALTA", "Baixa forte, vela pequena e recuperação acima do meio da primeira vela."))
        if a["close"] > a["open"] and small and first_strong and c["close"] < c["open"] and c["close"] < midpoint and last_strong:
            out.append(("Evening Star", "POTENCIAL BAIXA", "Alta forte, vela pequena e recuo abaixo do meio da primeira vela."))
        trio = cs[-3:]
        if all(z["close"] > z["open"] for z in trio):
            bodies = [parts(z)[0] for z in trio]; spans = [parts(z)[1] for z in trio]
            orderly = trio[0]["close"] < trio[1]["close"] < trio[2]["close"]
            opens_inside = all(min(trio[i-1]["open"], trio[i-1]["close"]) <= trio[i]["open"] <= max(trio[i-1]["open"], trio[i-1]["close"]) for i in (1,2))
            strong = all(s > 0 and b/s >= 0.50 for b,s in zip(bodies,spans))
            small_shadows = all(parts(z)[2] <= max(parts(z)[0]*0.5, 1e-12) for z in trio)
            if orderly and opens_inside and strong and small_shadows:
                out.append(("Three White Soldiers", "POTENCIAL ALTA", "Três velas de alta com fechos crescentes e corpos consistentes."))
        if all(z["close"] < z["open"] for z in trio):
            bodies = [parts(z)[0] for z in trio]; spans = [parts(z)[1] for z in trio]
            orderly = trio[0]["close"] > trio[1]["close"] > trio[2]["close"]
            opens_inside = all(min(trio[i-1]["open"], trio[i-1]["close"]) <= trio[i]["open"] <= max(trio[i-1]["open"], trio[i-1]["close"]) for i in (1,2))
            strong = all(s > 0 and b/s >= 0.50 for b,s in zip(bodies,spans))
            small_shadows = all(parts(z)[3] <= max(parts(z)[0]*0.5, 1e-12) for z in trio)
            if orderly and opens_inside and strong and small_shadows:
                out.append(("Three Black Crows", "POTENCIAL BAIXA", "Três velas de baixa com fechos decrescentes e corpos consistentes."))
    return out


def pattern_text(cs):
    found = detect_patterns(cs)
    if not found: return "Padrões nas últimas velas: nenhum dos 10 padrões foi reconhecido."
    return "Padrões reconhecidos nas últimas velas:\n" + "\n".join(f"• {n} — {d}. {detail}" for n,d,detail in found)


def candle_diagnostic(symbol, timeframe):
    cs, st = get_candle_data(symbol, timeframe)
    lines = [f"🔎 DIAGNÓSTICO DE VELAS — {symbol} / {timeframe}", f"Velas recebidas: {st['received']}",
             f"Velas fechadas válidas: {st['closed_valid']}", f"Velas abertas excluídas: {st['open_excluded']}",
             f"Registos inválidos: {st['invalid']}", f"Duplicados: {st['duplicates']}"]
    if cs:
        last = cs[-1]
        opened = datetime.fromtimestamp(last["epoch"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        closed = datetime.fromtimestamp(last["epoch"]+st["granularity"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        lines += ["", "Última vela FECHADA:", f"Abertura: {opened}", f"Fecho: {closed}", f"Open: {last['open']}",
                  f"High: {last['high']}", f"Low: {last['low']}", f"Close: {last['close']}", "", pattern_text(cs),
                  "", "Últimas três velas fechadas (mais antiga → mais recente):"]
        for c in cs[-3:]:
            stamp = datetime.fromtimestamp(c["epoch"], timezone.utc).strftime("%H:%M:%S UTC")
            lines.append(f"{stamp} | O:{c['open']} H:{c['high']} L:{c['low']} C:{c['close']}")
    else: lines.append("Não foi encontrada nenhuma vela fechada válida.")
    return "\n".join(lines)


def indicator_snapshot(cs):
    closes = [c["close"] for c in cs]
    e9, e21, e50 = ema(closes,9), ema(closes,21), ema(closes,50)
    rsi = rsi_wilder(closes)
    macd_value, macd_signal, histogram = macd(closes)
    adx_value, plus_di, minus_di = adx(cs)
    diff = (e9-e21)/e21*100 if e21 else 0.0
    return locals()


def evaluate_snapshot(cs):
    """Pontuação técnica centralizada. ADX mede força, nunca direcção."""
    v = indicator_snapshot(cs)
    e9, e21, e50 = v["e9"], v["e21"], v["e50"]
    rsi, diff = v["rsi"], v["diff"]
    hist, adx_value = v["histogram"], min(100.0, max(0.0, v["adx_value"]))
    plus_di, minus_di = v["plus_di"], v["minus_di"]
    last = cs[-1]

    # Componentes limitados para que um único indicador não domine o resultado.
    ema_score = 0
    if e9 > e21: ema_score += 12
    elif e9 < e21: ema_score -= 12
    if e21 > e50: ema_score += 10
    elif e21 < e50: ema_score -= 10
    if diff >= 0.025: ema_score += 8
    elif diff <= -0.025: ema_score -= 8

    rsi_score = 12 if 52 <= rsi <= 68 else -12 if 32 <= rsi <= 48 else 0
    macd_score = 15 if hist > 0 else -15 if hist < 0 else 0
    di_score = 15 if plus_di > minus_di * 1.10 else -15 if minus_di > plus_di * 1.10 else 0
    price_score = 8 if last["close"] > e50 else -8 if last["close"] < e50 else 0

    # ADX apenas aumenta/diminui a confiança da leitura; não dá direcção.
    raw_score = ema_score + rsi_score + macd_score + di_score + price_score
    strength_factor = 0.40 if adx_value < 15 else 0.48 if adx_value < 20 else 0.55 if adx_value < 25 else 1.0 if adx_value < 40 else 1.05
    score = max(-100.0, min(100.0, raw_score * strength_factor))

    patterns = detect_patterns(cs)
    pattern_direction = 0
    if any(d == "POTENCIAL ALTA" for _, d, _ in patterns): pattern_direction = 1
    if any(d == "POTENCIAL BAIXA" for _, d, _ in patterns): pattern_direction = -1
    # Padrão só confirma uma leitura já existente; não inicia sinal sozinho.
    pattern_confirmation = "nenhuma"
    if pattern_direction and score >= 30 and pattern_direction == 1:
        score = min(100.0, score + 4); pattern_confirmation = "confirmação potencial de alta"
    elif pattern_direction and score <= -30 and pattern_direction == -1:
        score = max(-100.0, score - 4); pattern_confirmation = "confirmação potencial de baixa"

    # Uma vela anormalmente grande pode distorcer RSI/MACD/DI; não emitir direcção nesse caso.
    recent_ranges = [c["high"] - c["low"] for c in cs[-21:-1]]
    current_range = last["high"] - last["low"]
    median_range = sorted(recent_ranges)[len(recent_ranges)//2] if recent_ranges else 0.0
    shock = median_range > 0 and current_range > 4.0 * median_range
    if shock:
        decision = "WAIT"
    elif score >= 35:
        decision = "RISE"
    elif score <= -35:
        decision = "FALL"
    else:
        decision = "WAIT"

    # Confiança é força/concordância técnica, NÃO probabilidade de lucro.
    confidence = min(95.0, abs(score))
    if decision == "WAIT": confidence = max(0.0, min(49.0, confidence))
    return {**v, "adx_value": adx_value, "score": score, "confidence": confidence,
            "decision": decision, "components": {"EMA": ema_score, "RSI": rsi_score,
            "MACD": macd_score, "DI": di_score, "preço/EMA50": price_score},
            "pattern_confirmation": pattern_confirmation, "patterns": patterns, "shock": shock}


def analyse(symbol, timeframe):
    cs, st = get_candle_data(symbol, timeframe)
    if len(cs) < 60:
        return "WAIT", (f"Histórico insuficiente: {len(cs)} velas fechadas válidas; são necessárias pelo menos 60. "
            f"Recebidas {st['received']}; abertas excluídas {st['open_excluded']}; inválidas {st['invalid']}; duplicadas {st['duplicates']}.")
    r = evaluate_snapshot(cs)
    e9,e21,e50,rsi = r["e9"],r["e21"],r["e50"],r["rsi"]
    adx_value,plus_di,minus_di,diff = r["adx_value"],r["plus_di"],r["minus_di"],r["diff"]
    macd_value,macd_signal,histogram = r["macd_value"],r["macd_signal"],r["histogram"]
    last = cs[-1]
    direction = "alta" if last["close"] > last["open"] else "baixa" if last["close"] < last["open"] else "neutra"
    ema_read = "alinhamento ascendente" if e9>e21>e50 else "alinhamento descendente" if e9<e21<e50 else "sem alinhamento completo"
    adx_read = "forte" if adx_value>=25 else "fraca" if adx_value<20 else "intermédia"
    di_read = "+DI acima de -DI" if plus_di>minus_di else "-DI acima de +DI" if minus_di>plus_di else "DI equilibrados"
    component_text = " | ".join(f"{k}: {v:+d}" for k,v in r["components"].items())
    explanation = (f"Dados: {len(cs)} velas fechadas válidas. Última vela: {direction}.\n"
        f"EMA9/EMA21: {diff:+.3f}%. EMA9: {e9:.5f} | EMA21: {e21:.5f} | EMA50: {e50:.5f} ({ema_read}).\n"
        f"RSI Wilder: {rsi:.1f}.\nMACD: {macd_value:.6f} | Sinal: {macd_signal:.6f} | Histograma: {histogram:.6f}.\n"
        f"ADX: {adx_value:.1f} ({adx_read}; mede força, não direcção) | +DI: {plus_di:.1f} | -DI: {minus_di:.1f} ({di_read}).\n"
        f"Pontuação: {r['score']:+.1f}/100 | Confiança técnica: {r['confidence']:.0f}/100.\n"
        f"Alerta de vela anormal: {'SIM — decisão bloqueada para WAIT' if r['shock'] else 'não'}.\n"
        f"Componentes: {component_text}.\nConfirmação de padrão: {r['pattern_confirmation']}.\n\n"
        f"{pattern_text(cs)}\n\nConfiança técnica não é probabilidade de lucro. Sinais exigem validação em conta demo.")
    return r["decision"], explanation


def analyse_multi_timeframe(symbol):
    """Agrega pontuações com pesos fixos; dados em falta reduzem cobertura."""
    weights = {"H1": 0.30, "M30": 0.25, "M15": 0.20, "M5": 0.15, "M1": 0.10}
    order = ("H1", "M30", "M15", "M5", "M1")
    results, errors = {}, {}
    for index, tf in enumerate(order):
        try:
            if index: time.sleep(MULTI_REQUEST_PAUSE)
            cs, stats = get_candle_data(symbol, tf)
            if len(cs) < 60:
                errors[tf] = f"histórico insuficiente ({len(cs)} velas válidas)"; continue
            results[tf] = evaluate_snapshot(cs)
        except Exception as exc:
            logging.warning("Falha multitemporal %s: %s", tf, exc)
            errors[tf] = "consulta indisponível"

    if not results:
        raise RuntimeError("Não foi possível obter dados suficientes em nenhuma temporalidade.")

    available_weight = sum(weights[tf] for tf in results)
    weighted_score = sum(weights[tf] * results[tf]["score"] for tf in results) / available_weight
    coverage = available_weight * 100
    all_five = len(results) == 5
    bullish = sum(1 for r in results.values() if r["decision"] == "RISE")
    bearish = sum(1 for r in results.values() if r["decision"] == "FALL")
    waiting = sum(1 for r in results.values() if r["decision"] == "WAIT")

    # Exigir contexto principal (H1/M30) e cobertura completa para confiança alta.
    higher = [results[t]["decision"] for t in ("H1", "M30") if t in results]
    directional = [x for x in higher if x != "WAIT"]
    same_higher = bool(directional) and len(set(directional)) == 1
    if coverage < 60 or not same_higher:
        decision = "WAIT"
    elif weighted_score >= 35 and bearish <= 1:
        decision = "RISE"
    elif weighted_score <= -35 and bullish <= 1:
        decision = "FALL"
    else:
        decision = "WAIT"

    confidence = min(95.0, abs(weighted_score) * (coverage / 100.0))
    if decision == "WAIT": confidence = min(49.0, confidence)
    level = "ALTA" if all_five and confidence >= 65 and decision != "WAIT" else "MÉDIA" if coverage >= 80 and confidence >= 45 and decision != "WAIT" else "BAIXA"

    lines = [f"🧭 ANÁLISE MULTITEMPORAL — {symbol}", ""]
    for tf in order:
        r = results.get(tf)
        if not r:
            lines.append(f"{tf}: {errors.get(tf, 'sem dados')} | peso {weights[tf]*100:.0f}%")
            continue
        lines.append(f"{tf}: {r['decision']} | pontuação {r['score']:+.1f} | EMA9/21 {r['diff']:+.3f}% | RSI {r['rsi']:.1f} | ADX {r['adx_value']:.1f} | peso {weights[tf]*100:.0f}%")
    lines += ["", f"Pontuação ponderada: {weighted_score:+.1f}/100.",
        f"Cobertura: {coverage:.0f}% ({len(results)}/5 temporalidades).",
        f"Confluência individual: {bullish} RISE | {bearish} FALL | {waiting} WAIT.",
        f"DECISÃO AGREGADA: {decision} | Confiança técnica: {confidence:.0f}/100 | Nível: {level}."]
    if not all_five:
        lines.append("⚠️ Faltam temporalidades; a confiança foi reduzida e não pode ser classificada como alta.")
    if decision == "WAIT":
        lines.append("Sem alinhamento suficiente entre pontuação e contexto H1/M30; aguardar é a decisão prudente.")
    lines += ["", "Pesos: H1 30% • M30 25% • M15 20% • M5 15% • M1 10%.",
        "ADX mede força, não direcção. Padrões de velas apenas confirmam; não criam sinais isoladamente.",
        "Confiança técnica representa concordância dos indicadores, NÃO probabilidade de lucro.",
        "⚠️ Análise experimental; não é aconselhamento financeiro nem garantia de lucro. Testa em conta demo."]
    return "\n".join(lines)

def run_multi_analysis(chat_id, symbol):
    send(chat_id, f"⏳ A comparar H1, M30, M15, M5 e M1 de {symbol}. As consultas serão controladas para respeitar os limites da Deriv...")
    try:
        report = analyse_multi_timeframe(symbol)
        send(chat_id, "🤖 MACUMU AI TRADER\n\n" + report,
             [[{"text":"🔄 Nova análise multitemporal", "callback_data":f"multi:{symbol}"}],
              [{"text":"📊 Sinal individual", "callback_data":"markets:0"}],
              [{"text":"🏠 Menu principal", "callback_data":"home"}]])
    except Exception:
        logging.exception("Falha na análise multitemporal")
        send(chat_id, "Não foi possível concluir a análise multitemporal. Tenta novamente mais tarde.")


def main_keyboard():
    return [[{"text":"📊 OBTER SINAL","callback_data":"markets:0"}],
            [{"text":"📈 VER MERCADOS","callback_data":"markets:0"}],
            [{"text":"🧭 ANÁLISE MULTITEMPORAL","callback_data":"markets_multi:0"}],
            [{"text":"ℹ️ AJUDA","callback_data":"help"}]]


def show_markets(chat_id, page=0, multi=False):
    available = symbols()
    if not available:
        send(chat_id,"Não foram encontrados índices sintéticos neste momento."); return
    pages = (len(available)+PAGE_SIZE-1)//PAGE_SIZE
    page = max(0,min(page,pages-1))
    selected = available[page*PAGE_SIZE:(page+1)*PAGE_SIZE]
    keyboard = [[{"text":f"{name} ({code})"[:60],"callback_data":f"market_multi:{code}" if multi else f"market:{code}"}] for code,name in selected]
    nav=[]
    if page>0: nav.append({"text":"⬅️ Anterior","callback_data":f"markets_multi:{page-1}" if multi else f"markets:{page-1}"})
    if page<pages-1: nav.append({"text":"Seguinte ➡️","callback_data":f"markets_multi:{page+1}" if multi else f"markets:{page+1}"})
    if nav: keyboard.append(nav)
    keyboard.append([{"text":"🏠 Menu principal","callback_data":"home"}])
    send(chat_id,f"📈 Escolhe o índice sintético para {'análise multitemporal' if multi else 'sinal individual'}:\nPágina {page+1} de {pages} • {len(available)} mercados.",keyboard)


def show_timeframes(chat_id,symbol):
    keyboard=[[{"text":tf,"callback_data":f"time:{symbol}:{tf}"} for tf in TIMEFRAMES[:3]],
              [{"text":tf,"callback_data":f"time:{symbol}:{tf}"} for tf in TIMEFRAMES[3:]],
              [{"text":"🔙 Voltar aos mercados","callback_data":"markets:0"}]]
    send(chat_id,f"Mercado seleccionado: {symbol}\nEscolhe a temporalidade:",keyboard)


def run_analysis(chat_id,symbol,timeframe):
    send(chat_id,f"⏳ A analisar {symbol} em {timeframe}. Aguarda...")
    try:
        decision, explanation = analyse(symbol,timeframe)
        send(chat_id,"🤖 MACUMU AI TRADER\n\n"+f"Mercado: {symbol}\nTemporalidade: {timeframe}\nDecisão: {decision}\n\n{explanation}\n\n"
            "⚠️ Análise experimental; não é aconselhamento financeiro nem garantia de lucro. Testa em conta demo.",
            [[{"text":"🔄 Novo sinal","callback_data":"markets:0"}],[{"text":"🏠 Menu principal","callback_data":"home"}]])
    except Exception:
        logging.exception("Falha na análise")
        send(chat_id,"Não foi possível concluir a análise. Verifica os dados e tenta novamente.")


def handle_message(message):
    chat_id=message.get("chat",{}).get("id")
    txt=(message.get("text") or "").strip()
    if not chat_id or not txt: return
    cmd=txt.split()[0].split("@")[0].lower()
    if cmd=="/start":
        send(chat_id,"🤖 MACUMU AI TRADER\n\nBem-vindo! Escolhe OBTER SINAL.\nComandos: /diagnostico R_100 M15 | /padroes R_100 M5 | /multi R_100",main_keyboard())
    elif cmd=="/help":
        send(chat_id,"Escolhe OBTER SINAL para um período ou ANÁLISE MULTITEMPORAL para comparar os cinco.\nRISE = subida; FALL = descida; WAIT = aguardar.\n/diagnostico R_100 M15\n/padroes R_100 M5\nA decisão combina EMA, RSI, MACD, DI e contexto de tendência; ADX mede apenas força.",main_keyboard())
    elif cmd=="/multi":
        p=txt.split()
        if len(p)!=2: send(chat_id,"Formato: /multi R_100")
        else: run_multi_analysis(chat_id,p[1].upper())
    elif cmd=="/markets":
        try: show_markets(chat_id)
        except Exception:
            logging.exception("Erro ao consultar mercados"); send(chat_id,"Não foi possível consultar os mercados.")
    elif cmd in ("/diagnostico","/diagnóstico","/padroes","/padrões"):
        p=txt.split()
        if len(p)!=3 or p[2].upper() not in TIMEFRAMES:
            send(chat_id,"Formato: /diagnostico R_100 M15 ou /padroes R_100 M5"); return
        try:
            symbol,tf=p[1].upper(),p[2].upper()
            if cmd in ("/diagnostico","/diagnóstico"): send(chat_id,candle_diagnostic(symbol,tf))
            else:
                cs,st=get_candle_data(symbol,tf)
                send(chat_id,f"🕯️ PADRÕES — {symbol} / {tf}\nVelas fechadas válidas: {st['closed_valid']}\n\n{pattern_text(cs)}\n\nOs padrões são heurísticos, precisam de contexto e não alteram os sinais.")
        except Exception:
            logging.exception("Erro no diagnóstico de padrões"); send(chat_id,"Não foi possível concluir o diagnóstico. Tenta novamente.")
    elif cmd=="/signals":
        p=txt.split()
        if len(p)!=3 or p[2].upper() not in TIMEFRAMES: send(chat_id,"Formato: /signals R_100 M1")
        else: run_analysis(chat_id,p[1].upper(),p[2].upper())
    else: send(chat_id,"Usa os botões abaixo para obter um sinal.",main_keyboard())


def handle_callback(callback):
    cid=callback.get("id"); data=callback.get("data",""); chat_id=callback.get("message",{}).get("chat",{}).get("id")
    if not cid or not chat_id: return
    answer_callback(cid)
    try:
        if data=="home": send(chat_id,"🤖 MACUMU AI TRADER\n\nO que pretendes fazer?",main_keyboard())
        elif data=="help": send(chat_id,"1. Clica OBTER SINAL. 2. Escolhe o índice. 3. Escolhe a temporalidade.\nA decisão combina vários indicadores; ADX mede apenas força.",main_keyboard())
        elif data.startswith("markets_multi:"): show_markets(chat_id,int(data.split(":",1)[1]),multi=True)
        elif data.startswith("markets:"): show_markets(chat_id,int(data.split(":",1)[1]))
        elif data.startswith("market_multi:"): run_multi_analysis(chat_id,data.split(":",1)[1])
        elif data.startswith("multi:"): run_multi_analysis(chat_id,data.split(":",1)[1])
        elif data.startswith("market:"): show_timeframes(chat_id,data.split(":",1)[1])
        elif data.startswith("time:"):
            _,symbol,tf=data.split(":")
            if tf not in TIMEFRAMES: send(chat_id,"Temporalidade inválida.",main_keyboard())
            else: run_analysis(chat_id,symbol,tf)
        else: send(chat_id,"Opção não reconhecida.",main_keyboard())
    except Exception:
        logging.exception("Erro ao processar botão"); send(chat_id,"Ocorreu um erro ao processar a opção. Tenta novamente.",main_keyboard())


@app.get("/")
def home(): return jsonify(service="MACUMU AI TRADER",status="online")

@app.get("/health")
def health(): return jsonify(status="ok")

@app.post("/telegram-webhook")
def webhook():
    if SECRET and request.headers.get("X-Telegram-Bot-Api-Secret-Token","")!=SECRET: return "forbidden",403
    update=request.get_json(silent=True) or {}
    message=update.get("message") or update.get("edited_message")
    callback=update.get("callback_query")
    try:
        if message: handle_message(message)
        elif callback: handle_callback(callback)
    except Exception: logging.exception("Erro ao processar actualização Telegram")
    return jsonify(ok=True)


def register_webhook():
    if TOKEN and PUBLIC:
        try:
            payload={"url":PUBLIC.rstrip("/")+"/telegram-webhook","allowed_updates":["message","edited_message","callback_query"]}
            if SECRET: payload["secret_token"]=SECRET
            tg("setWebhook",payload); logging.info("Webhook Telegram registado.")
        except Exception: logging.exception("Falha ao registar webhook.")
    else: logging.warning("Token Telegram ou URL pública do Render em falta.")

register_webhook()
