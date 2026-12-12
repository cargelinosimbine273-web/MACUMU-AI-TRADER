import os, time, json, urllib.request, urllib.parse
from websocket import create_connection

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
DERIV_WS = "wss://api.derivws.com/trading/v1/options/ws/public"

if not TELEGRAM_TOKEN:
    raise SystemExit("Falta configurar a variável TELEGRAM_BOT_TOKEN.")

def telegram(method, payload=None):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/{method}"
    data = urllib.parse.urlencode(payload or {}).encode()
    req = urllib.request.Request(url, data=data)
    with urllib.request.urlopen(req, timeout=40) as response:
        return json.loads(response.read().decode())

def deriv_request(payload):
    ws = create_connection(DERIV_WS, timeout=15)
    try:
        ws.send(json.dumps(payload))
        deadline = time.time() + 15
        while time.time() < deadline:
            msg = json.loads(ws.recv())
            if msg.get("error"):
                raise RuntimeError(msg["error"].get("message", "Erro na Deriv"))
            if msg.get("req_id") == payload.get("req_id"):
                return msg
        raise TimeoutError("A Deriv não respondeu a tempo.")
    finally:
        ws.close()

def get_symbols():
    data = deriv_request({"active_symbols": "brief", "req_id": 1})
    symbols = data.get("active_symbols", [])
    selected = []
    for item in symbols:
        name = str(item.get("display_name", ""))
        market = str(item.get("market", "")).lower()
        sub = str(item.get(" submarket", item.get("submarket", ""))).lower()
        if "synthetic" in market or "synthetic" in sub or "volatility" in name.lower() or "boom" in name.lower() or "crash" in name.lower() or "step" in name.lower() or "jump" in name.lower():
            selected.append((item.get("symbol"), name))
    return selected

def candles(symbol, granularity):
    data = deriv_request({
        "ticks_history": symbol, "count": 120, "end": "latest",
        "style": "candles", "granularity": granularity, "req_id": 2
    })
    return data.get("candles", [])

def ema(values, period):
    if len(values) < period:
        return None
    alpha = 2 / (period + 1)
    result = sum(values[:period]) / period
    for value in values[period:]:
        result = alpha * value + (1-alpha) * result
    return result

def rsi(values, period=14):
    if len(values) <= period:
        return None
    gains, losses = [], []
    for i in range(1, len(values)):
        change = values[i] - values[i-1]
        gains.append(max(change, 0))
        losses.append(max(-change, 0))
    avg_gain = sum(gains[-period:]) / period
    avg_loss = sum(losses[-period:]) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))

def analyse(symbol, timeframe):
    granularity = {"M1":60, "M5":300, "M15":900, "M30":1800, "H1":3600}[timeframe]
    rows = candles(symbol, granularity)
    closes = [float(x["close"]) for x in rows if "close" in x]
    if len(closes) < 40:
        return "WAIT", "Dados históricos insuficientes para uma análise responsável."
    fast, slow = ema(closes, 9), ema(closes, 21)
    momentum = rsi(closes)
    if fast is None or slow is None or momentum is None:
        return "WAIT", "Indicadores ainda não estão disponíveis."
    diff = (fast - slow) / slow * 100 if slow else 0
    if diff > 0.025 and 52 <= momentum <= 68:
        return "RISE", f"EMA 9 acima da EMA 21; RSI {momentum:.1f}. Confluência preliminar de alta."
    if diff < -0.025 and 32 <= momentum <= 48:
        return "FALL", f"EMA 9 abaixo da EMA 21; RSI {momentum:.1f}. Confluência preliminar de baixa."
    return "WAIT", f"Sem confluência suficiente. EMA diferencial {diff:.3f}% e RSI {momentum:.1f}."

def send(chat_id, text):
    telegram("sendMessage", {"chat_id": chat_id, "text": text})

def handle(chat_id, text):
    cmd = text.strip().split()[0].lower()
    if cmd in ("/start", "/start@macumuaitraderbot"):
        send(chat_id, "🤖 MACUMU AI TRADER\n\nBot iniciado.\n\n/markets — listar índices sintéticos detectados\n/signals SYMBOL M1 — pedir análise\n/help — instruções\n\n⚠️ Sinais experimentais, não são garantia de lucro. Confirme sempre na conta demo.")
    elif cmd in ("/help", "/help@macumuaitraderbot"):
        send(chat_id, "Como usar:\n/markets\n/signals 1HZ100V M1\n\nTemporalidades: M1, M5, M15, M30, H1.\nO motor pode responder RISE, FALL ou WAIT. WAIT significa não operar.")
    elif cmd.startswith("/markets"):
        try:
            items = get_symbols()
            if not items:
                send(chat_id, "Não consegui identificar índices sintéticos nesta resposta da Deriv. Tente novamente mais tarde.")
            else:
                lines = [f"{name} — {sym}" for sym, name in items[:60]]
                send(chat_id, "Índices sintéticos detectados:\n\n" + "\n".join(lines))
        except Exception as e:
            send(chat_id, f"Não foi possível consultar a Deriv: {e}")
    elif cmd.startswith("/signals"):
        parts = text.strip().split()
        if len(parts) != 3 or parts[2].upper() not in ("M1","M5","M15","M30","H1"):
            send(chat_id, "Formato correcto:\n/signals 1HZ100V M1")
            return
        symbol, tf = parts[1], parts[2].upper()
        try:
            signal, reason = analyse(symbol, tf)
            send(chat_id, f"MACUMU AI TRADER\nMercado: {symbol}\nTemporalidade: {tf}\nDecisão: {signal}\n\nAnálise: {reason}\n\nIsto é uma leitura técnica experimental, não uma previsão garantida. Teste primeiro em demo.")
        except Exception as e:
            send(chat_id, f"Falha ao analisar {symbol}: {e}")
    else:
        send(chat_id, "Comando não reconhecido. Envie /help.")

def main():
    print("MACUMU AI TRADER iniciado.")
    offset = None
    while True:
        try:
            params = {"timeout": 30}
            if offset is not None:
                params["offset"] = offset
            updates = telegram("getUpdates", params)
            for update in updates.get("result", []):
                offset = update["update_id"] + 1
                message = update.get("message") or update.get("edited_message")
                if message and message.get("text") and message.get("chat"):
                    handle(message["chat"]["id"], message["text"])
        except Exception as exc:
            print("Erro:", exc)
            time.sleep(5)

if __name__ == "__main__":
    main()
