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

TIMEFRAMES = ("M1", "M5", "M15", "M30", "H1")
PAGE_SIZE = 8


def tg(method, data=None):
    if not TOKEN:
        raise RuntimeError("TELEGRAM_BOT_TOKEN não configurado.")
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{TOKEN}/{method}",
        data=json.dumps(data or {}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as response:
        result = json.loads(response.read().decode())
    if not result.get("ok"):
        raise RuntimeError(str(result))
    return result


def send(chat_id, message, keyboard=None):
    payload = {"chat_id": chat_id, "text": message}
    if keyboard:
        payload["reply_markup"] = {"inline_keyboard": keyboard}
    tg("sendMessage", payload)


def answer_callback(callback_id, message=None):
    payload = {"callback_query_id": callback_id}
    if message:
        payload["text"] = message
    try:
        tg("answerCallbackQuery", payload)
    except Exception:
        logging.exception("Não foi possível responder ao botão.")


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
            or any(word in str(name).lower() for word in (
                "volatility", "boom", "crash", "step", "jump", "drift"
            ))
        )
        if code and is_synthetic:
            found.append((str(code), str(name)))

    unique = {code: name for code, name in found}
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


def main_keyboard():
    return [
        [{"text": "📊 OBTER SINAL", "callback_data": "markets:0"}],
        [{"text": "📈 VER MERCADOS", "callback_data": "markets:0"}],
        [{"text": "ℹ️ AJUDA", "callback_data": "help"}],
    ]


def show_markets(chat_id, page=0):
    available = symbols()
    if not available:
        send(chat_id, "Não foram encontrados índices sintéticos neste momento. Tenta novamente.")
        return

    pages = (len(available) + PAGE_SIZE - 1) // PAGE_SIZE
    page = max(0, min(page, pages - 1))
    start = page * PAGE_SIZE
    selected = available[start:start + PAGE_SIZE]

    keyboard = []
    for code, name in selected:
        label = f"{name} ({code})"
        keyboard.append([{
            "text": label[:60],
            "callback_data": f"market:{code}"
        }])

    navigation = []
    if page > 0:
        navigation.append({"text": "⬅️ Anterior", "callback_data": f"markets:{page-1}"})
    if page < pages - 1:
        navigation.append({"text": "Seguinte ➡️", "callback_data": f"markets:{page+1}"})
    if navigation:
        keyboard.append(navigation)
    keyboard.append([{"text": "🏠 Menu principal", "callback_data": "home"}])

    send(
        chat_id,
        f"📈 Escolhe o índice sintético:\nPágina {page+1} de {pages} "
        f"• {len(available)} mercados encontrados.",
        keyboard,
    )


def show_timeframes(chat_id, symbol):
    keyboard = [
        [
            {"text": tf, "callback_data": f"time:{symbol}:{tf}"}
            for tf in TIMEFRAMES[:3]
        ],
        [
            {"text": tf, "callback_data": f"time:{symbol}:{tf}"}
            for tf in TIMEFRAMES[3:]
        ],
        [{"text": "🔙 Voltar aos mercados", "callback_data": "markets:0"}],
    ]
    send(
        chat_id,
        f"Mercado seleccionado: {symbol}\n\nAgora escolhe a temporalidade:",
        keyboard,
    )


def run_analysis(chat_id, symbol, timeframe):
    send(chat_id, f"⏳ A analisar {symbol} em {timeframe}. Aguarda...")
    try:
        decision, explanation = analyse(symbol, timeframe)
        send(
            chat_id,
            "🤖 MACUMU AI TRADER\n\n"
            f"Mercado: {symbol}\n"
            f"Temporalidade: {timeframe}\n"
            f"Decisão: {decision}\n\n"
            f"{explanation}\n\n"
            "⚠️ Análise técnica experimental. Não é aconselhamento financeiro "
            "nem garantia de lucro. Confirma sempre os dados e testa em conta demo.",
            [[{"text": "🔄 Novo sinal", "callback_data": "markets:0"}],
             [{"text": "🏠 Menu principal", "callback_data": "home"}]],
        )
    except Exception as error:
        logging.exception("Falha na análise")
        send(
            chat_id,
            "Não foi possível concluir a análise.\n"
            f"Detalhe: {str(error)[:700]}",
            [[{"text": "Tentar novamente", "callback_data": f"time:{symbol}:{timeframe}"}],
             [{"text": "🏠 Menu principal", "callback_data": "home"}]],
        )


def handle_message(message):
    chat_id = message.get("chat", {}).get("id")
    text = (message.get("text") or "").strip()
    if not chat_id or not text:
        return

    command = text.split()[0].split("@")[0].lower()

    if command == "/start":
        send(
            chat_id,
            "🤖 MACUMU AI TRADER\n\n"
            "Bem-vindo! Agora podes obter sinais usando os botões, sem escrever comandos.\n\n"
            "Escolhe «OBTER SINAL», selecciona o mercado e a temporalidade.",
            main_keyboard(),
        )
    elif command == "/help":
        send(
            chat_id,
            "Como obter um sinal:\n"
            "1. Clica em OBTER SINAL.\n"
            "2. Escolhe um índice sintético.\n"
            "3. Escolhe M1, M5, M15, M30 ou H1.\n"
            "4. Aguarda o resultado.\n\n"
            "RISE = indicação de subida; FALL = indicação de descida; "
            "WAIT = sem confluência suficiente.\n"
            "Os sinais são experimentais. Usa primeiro uma conta demo.",
            main_keyboard(),
        )
    elif command == "/markets":
        try:
            show_markets(chat_id, 0)
        except Exception as error:
            logging.exception("Erro ao consultar mercados")
            send(chat_id, "Não foi possível consultar os mercados: " + str(error)[:500])
    elif command == "/signals":
        parts = text.split()
        if len(parts) != 3 or parts[2].upper() not in TIMEFRAMES:
            send(chat_id, "Formato: /signals 1HZ100V M1")
            return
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
            send(
                chat_id,
                "1. Clica em OBTER SINAL.\n"
                "2. Escolhe o índice.\n"
                "3. Escolhe a temporalidade.\n"
                "4. Aguarda a análise.\n\n"
                "RISE = subida; FALL = descida; WAIT = aguardar. "
                "Sinais experimentais: testa em demo.",
                main_keyboard(),
            )
        elif data.startswith("markets:"):
            page = int(data.split(":", 1)[1])
            show_markets(chat_id, page)
        elif data.startswith("market:"):
            symbol = data.split(":", 1)[1]
            show_timeframes(chat_id, symbol)
        elif data.startswith("time:"):
            _, symbol, timeframe = data.split(":")
            if timeframe not in TIMEFRAMES:
                send(chat_id, "Temporalidade inválida. Escolhe novamente.", main_keyboard())
                return
            run_analysis(chat_id, symbol, timeframe)
        else:
            send(chat_id, "Opção não reconhecida. Usa o menu principal.", main_keyboard())
    except Exception as error:
        logging.exception("Erro ao processar botão")
        send(chat_id, "Ocorreu um erro: " + str(error)[:500], main_keyboard())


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
    callback = update.get("callback_query")

    try:
        if message:
            handle_message(message)
        elif callback:
            handle_callback(callback)
    except Exception:
        logging.exception("Erro ao processar actualização Telegram")

    return jsonify(ok=True)


def register_webhook():
    if TOKEN and PUBLIC:
        try:
            payload = {
                "url": PUBLIC.rstrip("/") + "/telegram-webhook",
                "allowed_updates": ["message", "callback_query"],
            }
            if SECRET:
                payload["secret_token"] = SECRET
            tg("setWebhook", payload)
            logging.info("Webhook do Telegram registado para mensagens e botões.")
        except Exception:
            logging.exception("Falha ao registar webhook.")
    else:
        logging.warning("Token Telegram ou URL pública do Render em falta.")


register_webhook()
