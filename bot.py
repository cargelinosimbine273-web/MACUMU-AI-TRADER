import os, json, time, math, logging, urllib.request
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
        try:
            ws.close()
        except Exception:
            pass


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


def get_candle_data(symbol, timeframe):
    gran = GRANULARITIES[timeframe]
    response = deriv({"ticks_history": symbol, "count": 150, "end": "latest",
                      "style": "candles", "granularity": gran, "req_id": 102})
    raw = response.get("candles") or []
    now, valid, seen = int(time.time()), [], set()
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
    return valid, {"received": len(raw), "closed_valid": len(valid), "open_excluded": open_count,
                   "invalid": invalid, "duplicates": duplicates, "granularity": gran}


def ema(values, period):
    if len(values) < period:
        raise ValueError("Histórico insuficiente para EMA")
    alpha, result = 2 / (period + 1), sum(values[:period]) / period
    for value in values[period:]:
        result = alpha * value + (1 - alpha) * result
    return result


def rsi_wilder(values, period=14):
    if len(values) <= period:
        raise ValueError("Histórico insuficiente para RSI")
    changes = [values[i] - values[i-1] for i in range(1, len(values))]
    gain = sum(max(x, 0) for x in changes[:period]) / period
    loss = sum(max(-x, 0) for x in changes[:period]) / period
    for x in changes[period:]:
        gain = (gain * (period-1) + max(x, 0)) / period
        loss = (loss * (period-1) + max(-x, 0)) / period
    if loss == 0:
        return 100.0 if gain else 50.0
    return 100 - 100 / (1 + gain / loss)


def parts(c):
    body = abs(c["close"] - c["open"])
    span = c["high"] - c["low"]
    return body, span, c["high"] - max(c["open"], c["close"]), min(c["open"], c["close"]) - c["low"]


def detect_patterns(cs):
    """Reconhece dez padrões nas velas fechadas; não emite sinais de negociação."""
    out = []
    if not cs:
        return out
    x = cs[-1]
    body, span, upper, lower = parts(x)
    if span <= 0:
        return out
    safe = max(body, span * .01)
    pos = (min(x["open"], x["close"]) - x["low"]) / span
    if body <= span * .10:
        out.append(("Doji", "NEUTRO", "Corpo muito pequeno face à amplitude."))
    if lower >= 2*safe and upper <= .35*safe and pos >= .55:
        out.append(("Hammer (martelo)", "POTENCIAL ALTA", "Sombra inferior longa; corpo junto à parte superior."))
    if upper >= 2*safe and lower <= .35*safe and pos <= .35:
        out.append(("Shooting Star", "POTENCIAL BAIXA", "Sombra superior longa; corpo junto à parte inferior."))
    if upper >= 2*safe and lower <= .35*safe and pos >= .55:
        out.append(("Inverted Hammer", "POTENCIAL ALTA", "Sombra superior longa; requer confirmação posterior."))
    if len(cs) >= 2:
        p = cs[-2]
        if p["close"] < p["open"] < x["close"] and x["open"] <= p["close"]:
            out.append(("Bullish Engulfing", "POTENCIAL ALTA", "Corpo actual de alta envolve o corpo anterior de baixa."))
        if p["close"] > p["open"] > x["close"] and x["open"] >= p["close"]:
            out.append(("Bearish Engulfing", "POTENCIAL BAIXA", "Corpo actual de baixa envolve o corpo anterior de alta."))
    if len(cs) >= 3:
        a, b, c = cs[-3:]
        ab, ar, _, _ = parts(a)
        bb, br, _, _ = parts(b)
        cb, cr, _, _ = parts(c)
        small = br > 0 and bb <= br * .30
        if a["close"] < a["open"] and small and c["close"] > c["open"] and c["close"] > (a["open"]+a["close"])/2:
            out.append(("Morning Star", "POTENCIAL ALTA", "Baixa, vela pequena e recuperação acima do meio da primeira vela."))
        if a["close"] > a["open"] and small and c["close"] < c["open"] and c["close"] < (a["open"]+a["close"])/2:
            out.append(("Evening Star", "POTENCIAL BAIXA", "Alta, vela pequena e recuo abaixo do meio da primeira vela."))
        trio = cs[-3:]
        if all(z["close"] > z["open"] for z in trio) and trio[0]["close"] < trio[1]["close"] < trio[2]["close"]:
            if all(parts(z)[2] <= max(parts(z)[0], 1e-12)*.5 for z in trio):
                out.append(("Three White Soldiers", "POTENCIAL ALTA", "Três velas de alta com fechos progressivamente superiores."))
        if all(z["close"] < z["open"] for z in trio) and trio[0]["close"] > trio[1]["close"] > trio[2]["close"]:
            if all(parts(z)[3] <= max(parts(z)[0], 1e-12)*.5 for z in trio):
                out.append(("Three Black Crows", "POTENCIAL BAIXA", "Três velas de baixa com fechos progressivamente inferiores."))
    return out


def pattern_text(cs):
    found = detect_patterns(cs)
    if not found:
        return "Padrões nas últimas velas: nenhum dos 10 padrões foi reconhecido."
    return "Padrões reconhecidos nas últimas velas:\n" + "\n".join(
        f"• {name} — {direction}. {detail}" for name, direction, detail in found)


def candle_diagnostic(symbol, timeframe):
    cs, st = get_candle_data(symbol, timeframe)
    lines = [f"🔎 DIAGNÓSTICO DE VELAS — {symbol} / {timeframe}",
             f"Velas recebidas: {st['received']}", f"Velas fechadas válidas: {st['closed_valid']}",
             f"Velas abertas excluídas: {st['open_excluded']}", f"Registos inválidos: {st['invalid']}",
             f"Duplicados: {st['duplicates']}"]
    if cs:
        last = cs[-1]
        opened = datetime.fromtimestamp(last["epoch"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        closed = datetime.fromtimestamp(last["epoch"]+st["granularity"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        lines += ["", "Última vela FECHADA:", f"Abertura: {opened}", f"Fecho: {closed}",
                  f"Open: {last['open']}", f"High: {last['high']}", f"Low: {last['low']}",
                  f"Close: {last['close']}", "", pattern_text(cs)]
    else:
        lines.append("Não foi encontrada nenhuma vela fechada válida.")
    return "\n".join(lines)


def analyse(symbol, timeframe):
    cs, st = get_candle_data(symbol, timeframe)
    if len(cs) < 40:
        return "WAIT", (f"Histórico insuficiente: {len(cs)} velas fechadas válidas. "
                        f"Recebidas {st['received']}; abertas excluídas {st['open_excluded']}; "
                        f"inválidas {st['invalid']}; duplicadas {st['duplicates']}.")
    closes = [c["close"] for c in cs]
    e9, e21, rsi = ema(closes, 9), ema(closes, 21), rsi_wilder(closes)
    diff = (e9-e21)/e21*100 if e21 else 0
    last = cs[-1]
    direction = "alta" if last["close"] > last["open"] else "baixa" if last["close"] < last["open"] else "neutra"
    # Regras anteriores preservadas: padrões ainda NÃO alteram RISE/FALL/WAIT.
    if diff > .025 and 52 <= rsi <= 68:
        decision = "RISE"
    elif diff < -.025 and 32 <= rsi <= 48:
        decision = "FALL"
    else:
        decision = "WAIT"
    return decision, (f"Dados: {len(cs)} velas fechadas válidas. Última vela: {direction}. "
        f"EMA9/EMA21: {diff:+.3f}%; RSI Wilder: {rsi:.1f}.\n\n{pattern_text(cs)}\n\n"
        "Os padrões são informativos nesta etapa e não alteram a decisão.")


def main_keyboard():
    return [[{"text": "📊 OBTER SINAL", "callback_data": "markets:0"}],
            [{"text": "📈 VER MERCADOS", "callback_data": "markets:0"}],
            [{"text": "ℹ️ AJUDA", "callback_data": "help"}]]


def show_markets(chat_id, page=0):
    available = symbols()
    if not available:
        send(chat_id, "Não foram encontrados índices sintéticos neste momento.")
        return
    pages = (len(available)+PAGE_SIZE-1)//PAGE_SIZE
    page = max(0, min(page, pages-1))
    selected = available[page*PAGE_SIZE:(page+1)*PAGE_SIZE]
    keyboard = [[{"text": f"{name} ({code})"[:60], "callback_data": f"market:{code}"}] for code, name in selected]
    nav = []
    if page > 0: nav.append({"text": "⬅️ Anterior", "callback_data": f"markets:{page-1}"})
    if page < pages-1: nav.append({"text": "Seguinte ➡️", "callback_data": f"markets:{page+1}"})
    if nav: keyboard.append(nav)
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
        send(chat_id, "🤖 MACUMU AI TRADER\n\n" + f"Mercado: {symbol}\nTemporalidade: {timeframe}\n"
             f"Decisão: {decision}\n\n{explanation}\n\n"
             "⚠️ Análise experimental; não é aconselhamento financeiro nem garantia de lucro. Testa em conta demo.",
             [[{"text": "🔄 Novo sinal", "callback_data": "markets:0"}],
              [{"text": "🏠 Menu principal", "callback_data": "home"}]])
    except Exception:
        logging.exception("Falha na análise")
        send(chat_id, "Não foi possível concluir a análise. Verifica os dados e tenta novamente.")


def handle_message(message):
    chat_id = message.get("chat", {}).get("id")
    txt = (message.get("text") or "").strip()
    if not chat_id or not txt: return
    cmd = txt.split()[0].split("@")[0].lower()
    if cmd == "/start":
        send(chat_id, "🤖 MACUMU AI TRADER\n\nBem-vindo! Escolhe OBTER SINAL.\n"
             "Comandos: /diagnostico R_100 M15 | /padroes R_100 M5", main_keyboard())
    elif cmd == "/help":
        send(chat_id, "Escolhe OBTER SINAL, mercado e temporalidade.\nRISE = subida; FALL = descida; WAIT = aguardar.\n"
             "/diagnostico R_100 M15\n/padroes R_100 M5\nOs padrões ainda não alteram os sinais.", main_keyboard())
    elif cmd == "/markets":
        try: show_markets(chat_id)
        except Exception:
            logging.exception("Erro ao consultar mercados")
            send(chat_id, "Não foi possível consultar os mercados.")
    elif cmd in ("/diagnostico", "/diagnóstico", "/padroes", "/padrões"):
        p = txt.split()
        if len(p) != 3 or p[2].upper() not in TIMEFRAMES:
            send(chat_id, "Formato: /diagnostico R_100 M15 ou /padroes R_100 M5")
            return
        try:
            symbol, tf = p[1].upper(), p[2].upper()
            if cmd in ("/diagnostico", "/diagnóstico"):
                send(chat_id, candle_diagnostic(symbol, tf))
            else:
                cs, st = get_candle_data(symbol, tf)
                send(chat_id, f"🕯️ PADRÕES — {symbol} / {tf}\nVelas fechadas válidas: {st['closed_valid']}\n\n"
                     f"{pattern_text(cs)}\n\nOs padrões são experimentais e não alteram os sinais.")
        except Exception:
            logging.exception("Erro no diagnóstico de padrões")
            send(chat_id, "Não foi possível concluir o diagnóstico. Tenta novamente.")
    elif cmd == "/signals":
        p = txt.split()
        if len(p) != 3 or p[2].upper() not in TIMEFRAMES:
            send(chat_id, "Formato: /signals R_100 M1")
        else:
            run_analysis(chat_id, p[1].upper(), p[2].upper())
    else:
        send(chat_id, "Usa os botões abaixo para obter um sinal.", main_keyboard())


def handle_callback(callback):
    cid = callback.get("id")
    data = callback.get("data", "")
    chat_id = callback.get("message", {}).get("chat", {}).get("id")
    if not cid or not chat_id: return
    answer_callback(cid)
    try:
        if data == "home":
            send(chat_id, "🤖 MACUMU AI TRADER\n\nO que pretendes fazer?", main_keyboard())
        elif data == "help":
            send(chat_id, "1. Clica OBTER SINAL. 2. Escolhe o índice. 3. Escolhe a temporalidade.\n"
                 "Padrões de velas são apenas informativos nesta etapa.", main_keyboard())
        elif data.startswith("markets:"):
            show_markets(chat_id, int(data.split(":", 1)[1]))
        elif data.startswith("market:"):
            show_timeframes(chat_id, data.split(":", 1)[1])
        elif data.startswith("time:"):
            _, symbol, tf = data.split(":")
            if tf not in TIMEFRAMES: send(chat_id, "Temporalidade inválida.", main_keyboard())
            else: run_analysis(chat_id, symbol, tf)
        else:
            send(chat_id, "Opção não reconhecida.", main_keyboard())
    except Exception:
        logging.exception("Erro ao processar botão")
        send(chat_id, "Ocorreu um erro ao processar a opção. Tenta novamente.", main_keyboard())


@app.get("/")
def home():
    return jsonify(service="MACUMU AI TRADER", status="online")


@app.get("/health")
def health():
    return jsonify(status="ok")


@app.post("/telegram-webhook")
def webhook():
    if SECRET and request.headers.get("X-Telegram-Bot-Api-Secret-Token", "") != SECRET:
        return "forbidden", 403
    update = request.get_json(silent=True) or {}
    message = update.get("message") or update.get("edited_message")
    callback = update.get("callback_query")
    try:
        if message: handle_message(message)
        elif callback: handle_callback(callback)
    except Exception:
        logging.exception("Erro ao processar actualização Telegram")
    return jsonify(ok=True)


def register_webhook():
    if TOKEN and PUBLIC:
        try:
            payload = {"url": PUBLIC.rstrip("/")+"/telegram-webhook",
                       "allowed_updates": ["message", "edited_message", "callback_query"]}
            if SECRET: payload["secret_token"] = SECRET
            tg("setWebhook", payload)
            logging.info("Webhook Telegram registado.")
        except Exception:
            logging.exception("Falha ao registar webhook.")
    else:
        logging.warning("Token Telegram ou URL pública do Render em falta.")


register_webhook()
