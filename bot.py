import os
import json
import logging
import urllib.request

from flask import Flask, request, jsonify
from websocket import create_connection

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)

TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
SECRET = os.getenv("TELEGRAM_WEBHOOK_SECRET", "").strip()
PUBLIC = os.getenv("RENDER_EXTERNAL_URL", "").strip()
WS = "wss://api.derivws.com/trading/v1/options/ws/public"


def tg(method, data=None):
    if not TOKEN:
        raise RuntimeError("TELEGRAM_BOT_TOKEN não configurado.")
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{TOKEN}/{method}",
        data=json.dumps(data or {}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=25) as response:
        result = json.loads(response.read().decode())
    if not result.get("ok"):
        raise RuntimeError(str(result))
    return result


def send(chat_id, message):
    tg("sendMessage", {"chat_id": chat_id, "text": message})


def deriv(data):
    ws = create_connection(WS, timeout=25)
    try:
        ws.send(json.dumps(data))
        while True:
            response = json.loads(ws.recv())
            if response.get("error"):
                error = response["error"]
                raise RuntimeError(error.get("message", "Erro da API Deriv"))
            if response.get("req_id") == data.get("req_id"):
                return response
    finally:
        ws.close()


def symbols():
    response = deriv({"active_symbols": "brief", "req_id": 101})
    rows = response.get("active_symbols") or []
    found = []

    for item in rows:
        # API actual: underlying_symbol e underlying_symbol_name.
        # API antiga: symbol e display_name.
        code = item.get("underlying_symbol") or item.get("symbol")
        name = (
            item.get("underlying_symbol_name")
            or item.get("display_name")
            or code
        )
        market = str(item.get("market") or "").lower()
        subgroup = str(item.get("subgroup") or "").lower()
        submarket = str(item.get("submarket") or "").lower()

        is_synthetic = (
            market == "synthetic_index"
            or "synthetic" in market
            or "synthetic" in subgroup
            or "synthetic" in submarket
            or subgroup == "synthetics"
            or any(word in str(name).lower()
                   for word in ("volatility", "boom", "crash", "step", "jump", "drift"))
        )

        if code and is_synthetic:
            found.append((str(code), str(name)))

    unique = {}
    for code, name in found:
        unique[code] = name
    return sorted(unique.items(), key=lambda pair: pair[1].lower())


def ema(values, period):
    alpha = 2 / (period + 1)
    result = sum(values[:period]) / period
    for value in values[period:]:
        result = alpha * value + (1 - alpha) * result
    return result


def rsi(values, period=14):
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    recent = changes[-period:]
    gains = sum(max(change, 0) for change in recent) / period
    losses = sum(max(-change, 0) for change in recent) / period
    if losses == 0:
        return 100.0
    return 100 - (100 / (1 + gains / losses))


def analyse(symbol, timeframe):
    granularity = {
        "M1": 60, "M5": 300, "M15": 900, "M30": 1800, "H1": 3600
    }[timeframe]

    response = deriv({
        "ticks_history": symbol,
        "count": 120,
        "end": "latest",
        "style": "candles",
        "granularity": granularity,
        "req_id": 102,
    })

    candles = response.get("candles") or []
    closes = [
        float(candle["close"])
        for candle in candles
        if candle.get("close") is not None
    ]

    if len(closes) < 40:
        return "WAIT", "Histórico insuficiente para análise."

    ema9 = ema(closes, 9)
    ema21 = ema(closes, 21)
    current_rsi = rsi(closes)
    difference = ((ema9 - ema21) / ema21 * 100) if ema21 else 0

    if difference > 0.025 and 52 <= current_rsi <= 68:
        return "RISE", f"EMA 9 acima da EMA 21; RSI {current_rsi:.1f}."
    if difference < -0.025 and 32 <= current_rsi <= 48:
        return "FALL", f"EMA 9 abaixo da EMA 21; RSI {current_rsi:.1f}."
    return "WAIT", (
        f"Sem confluência suficiente. Diferença EMA {difference:.3f}%; "
        f"RSI {current_rsi:.1f}."
    )


def handle(message):
    chat_id = message.get("chat", {}).get("id")
    text = (message.get("text") or "").strip()
    if not chat_id or not text:
        return

    command = text.split()[0].split("@")[0].lower()

    if command == "/start":
        send(
            chat_id,
            "🤖 MACUMU AI TRADER\n\n"
            "/start — iniciar\n"
            "/help — ajuda\n"
            "/markets — listar índices sintéticos\n"
            "/signals SYMBOL M1 — análise experimental\n\n"
            "Use primeiro /markets. Sinais experimentais; teste apenas em demo."
        )

    elif command == "/help":
        send(
            chat_id,
            "Use /markets para listar os símbolos. "
            "Depois: /signals 1HZ100V M1.\n"
            "Temporalidades: M1, M5, M15, M30 e H1.\n"
            "WAIT significa não operar."
        )

    elif command == "/markets":
        try:
            available = symbols()
            if not available:
                send(
                    chat_id,
                    "A Deriv respondeu, mas não foram identificados índices sintéticos. "
                    "Tenta novamente mais tarde."
                )
                return
            lines = [f"• {name} — {code}" for code, name in available[:60]]
            send(
                chat_id,
                "Índices sintéticos encontrados na Deriv:\n\n"
                + "\n".join(lines)
                + f"\n\nTotal identificado: {len(available)}"
            )
        except Exception as error:
            logging.exception("Erro ao consultar símbolos da Deriv")
            send(chat_id, "Não foi possível consultar a Deriv: " + str(error))

    elif command == "/signals":
        parts = text.split()
        if len(parts) != 3 or parts[2].upper() not in ("M1", "M5", "M15", "M30", "H1"):
            send(chat_id, "Formato: /signals 1HZ100V M1")
            return

        symbol = parts[1].upper()
        timeframe = parts[2].upper()
        try:
            decision, explanation = analyse(symbol, timeframe)
            send(
                chat_id,
                "MACUMU AI TRADER\n"
                f"Mercado: {symbol}\n"
                f"Temporalidade: {timeframe}\n"
                f"Decisão: {decision}\n\n"
                f"{explanation}\n\n"
                "Análise técnica experimental; não é aconselhamento financeiro "
                "nem garantia de lucro. Teste em conta demo."
            )
        except Exception as error:
            logging.exception("Falha na análise")
            send(chat_id, "Falha na análise: " + str(error))

    else:
        send(chat_id, "Comando desconhecido. Envie /help.")


@app.get("/")
def home():
    return jsonify(service="MACUMU AI TRADER", status="online")


@app.get("/health")
def health():
    return jsonify(status="ok")


@app.post("/telegram-webhook")
def webhook():
    if SECRET and request.headers.get(
        "X-Telegram-Bot-Api-Secret-Token", ""
    ) != SECRET:
        return "forbidden", 403

    update = request.get_json(silent=True) or {}
    message = update.get("message") or update.get("edited_message")
    if message:
        try:
            handle(message)
        except Exception:
            logging.exception("Erro ao processar actualização Telegram")

    return jsonify(ok=True)


def register_webhook():
    if TOKEN and PUBLIC:
        try:
            payload = {"url": PUBLIC.rstrip("/") + "/telegram-webhook"}
            if SECRET:
                payload["secret_token"] = SECRET
            tg("setWebhook", payload)
            logging.info("Webhook do Telegram registado.")
        except Exception:
            logging.exception("Falha ao registar webhook.")
    else:
        logging.warning("Token Telegram ou URL pública do Render em falta.")


register_webhook()
