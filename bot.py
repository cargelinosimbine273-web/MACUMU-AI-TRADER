import os
import json
import time
import math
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
GRANULARITIES = {"M1": 60, "M5": 300, "M15": 900, "M30": 1800, "H1": 3600}
PAGE_SIZE = 8
DERIV_TIMEOUT = 25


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
        raise RuntimeError("A API do Telegram devolveu uma resposta de erro.")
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
    expected_id = data.get("req_id")
    deadline = time.monotonic() + DERIV_TIMEOUT
    ws = create_connection(WS, timeout=DERIV_TIMEOUT)
    try:
        ws.send(json.dumps(data))
        while time.monotonic() < deadline:
            ws.settimeout(max(1, deadline - time.monotonic()))
            try:
                response = json.loads(ws.recv())
            except Exception as error:
                raise RuntimeError("Tempo esgotado ao consultar os dados da Deriv.") from error
            if response.get("error"):
                error = response["error"]
                raise RuntimeError(error.get("message", "Erro da API Deriv"))
            if expected_id is None or response.get("req_id") == expected_id:
                return response
        raise RuntimeError("A Deriv não respondeu dentro do tempo permitido.")
    finally:
        try:
            ws.close()
        except Exception:
            pass


def symbols():
    response = deriv({"active_symbols": "brief", "req_id": 101})
    rows = response.get("active_symbols") or []
    found = []
    for item in rows:
        code = item.get("underlying_symbol") or item.get("symbol")
        name = item.get("underlying_symbol_name") or item.get("display_name") or code
        market = str(item.get("market") or "").lower()
        subgroup = str(item.get("subgroup") or "").lower()
        submarket = str(item.get("submarket") or "").lower()
        is_synthetic = (
            market == "synthetic_index" or "synthetic" in market
            or "synthetic" in subgroup or "synthetic" in submarket
            or subgroup == "synthetics"
            or any(word in str(name).lower() for word in
                   ("volatility", "boom", "crash", "step", "jump", "drift"))
        )
        if code and is_synthetic:
            found.append((str(code), str(name)))
    unique = {code: name for code, name in found}
    return sorted(unique.items(), key=lambda pair: pair[1].lower())


def ema(values, period):
    if period <= 0 or len(values) < period:
        raise ValueError("Dados insuficientes para calcular EMA.")
    alpha = 2 / (period + 1)
    result = sum(values[:period]) / period
    for value in values[period:]:
        result = alpha * value + (1 - alpha) * result
    return result


def rsi(values, period=14):
    if len(values) < period + 1:
        raise ValueError("Dados insuficientes para calcular RSI.")
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    recent = changes[-period:]
    gains = sum(max(change, 0) for change in recent) / period
    losses = sum(max(-change, 0) for change in recent) / period
    if gains == 0 and losses == 0:
        return 50.0
    if losses == 0:
        return 100.0
    if gains == 0:
        return 0.0
    return 100 - (100 / (1 + gains / losses))


def extract_closed_closes(candles, granularity, now=None):
    """Valida, ordena e deduplica velas; exclui qualquer vela ainda aberta."""
    now = time.time() if now is None else float(now)
    by_epoch = {}
    for candle in candles:
        try:
            epoch = int(candle["epoch"])
            close = float(candle["close"])
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        if epoch <= 0 or not math.isfinite(close) or close <= 0:
            continue
        # epoch é a abertura da vela; o fecho tem de já ter ocorrido.
        if epoch + granularity > now - 2:
            continue
        by_epoch[epoch] = close
    return [by_epoch[epoch] for epoch in sorted(by_epoch)]


def analyse(symbol, timeframe):
    if timeframe not in GRANULARITIES:
        raise ValueError("Temporalidade não suportada.")
    symbol = str(symbol).strip()
    if not symbol or len(symbol) > 32:
        raise ValueError("Símbolo de mercado inválido.")

    granularity = GRANULARITIES[timeframe]
    response = deriv({
        "ticks_history": symbol, "count": 150, "end": "latest",
        "style": "candles", "granularity": granularity, "req_id": 102,
    })
    candles = response.get("candles")
    if not isinstance(candles, list):
        return "WAIT", "A Deriv não devolveu uma lista válida de velas."

    closes = extract_closed_closes(candles, granularity)
    if len(closes) < 40:
        return "WAIT", (
            f"Histórico fechado insuficiente: {len(closes)} velas válidas. "
            "Não será produzido um sinal com dados incompletos."
        )

    ema9 = ema(closes, 9)
    ema21 = ema(closes, 21)
    current_rsi = rsi(closes)
    difference = ((ema9 - ema21) / ema21 * 100) if ema21 else 0.0

    # Mantidos os critérios anteriores nesta etapa. Ainda não são validados.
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
    selected = available[page * PAGE_SIZE:(page + 1) * PAGE_SIZE]
    keyboard = []
    for code, name in selected:
        keyboard.append([{"text": f"{name} ({code})"[:60],
                          "callback_data": f"market:{code}"}])
    navigation = []
    if page > 0:
        navigation.append({"text": "⬅️ Anterior", "callback_data": f"markets:{page-1}"})
    if page < pages - 1:
        navigation.append({"text": "Seguinte ➡️", "callback_data": f"markets:{page+1}"})
    if navigation:
        keyboard.append(navigation)
    keyboard.append([{"text": "🏠 Menu principal", "callback_data": "home"}])
    send(chat_id, f"📈 Escolhe o índice sintético:\nPágina {page+1} de {pages} • "
                  f"{len(available)} mercados encontrados.", keyboard)


def show_timeframes(chat_id, symbol):
    keyboard = [
        [{"text": tf, "callback_data": f"time:{symbol}:{tf}"} for tf in TIMEFRAMES[:3]],
        [{"text": tf, "callback_data": f"time:{symbol}:{tf}"} for tf in TIMEFRAMES[3:]],
        [{"text": "🔙 Voltar aos mercados", "callback_data": "markets:0"}],
    ]
    send(chat_id, f"Mercado seleccionado: {symbol}\n\nAgora escolhe a temporalidade:", keyboard)


def run_analysis(chat_id, symbol, timeframe):
    send(chat_id, f"⏳ A analisar {symbol} em {timeframe}. Aguarda...")
    try:
        decision, explanation = analyse(symbol, timeframe)
        send(chat_id,
             "🤖 MACUMU AI TRADER\n\n"
             f"Mercado: {symbol}\nTemporalidade: {timeframe}\n"
             f"Decisão: {decision}\n\n{explanation}\n\n"
             "⚠️ Análise técnica experimental. Não é aconselhamento financeiro "
             "nem garantia de lucro. Confirma sempre os dados e testa em conta demo.",
             [[{"text": "🔄 Novo sinal", "callback_data": "markets:0"}],
              [{"text": "🏠 Menu principal", "callback_data": "home"}]])
    except Exception:
        logging.exception("Falha na análise")
        send(chat_id, "Não foi possível concluir a análise. Tenta novamente mais tarde.",
             [[{"text": "Tentar novamente", "callback_data": f"time:{symbol}:{timeframe}"}],
              [{"text": "🏠 Menu principal", "callback_data": "home"}]])


def handle_message(message):
    chat_id = message.get("chat", {}).get("id")
    text = (message.get("text") or "").strip()
    if not chat_id or not text:
        return
    command = text.split()[0].split("@")[0].lower()
    if command == "/start":
        send(chat_id, "🤖 MACUMU AI TRADER\n\n"
                      "Bem-vindo! Agora podes obter sinais usando os botões, sem escrever comandos.\n\n"
                      "Escolhe «OBTER SINAL», selecciona o mercado e a temporalidade.",
             main_keyboard())
    elif command == "/help":
        send(chat_id, "Como obter um sinal:\n1. Clica em OBTER SINAL.\n"
                      "2. Escolhe um índice sintético.\n3. Escolhe M1, M5, M15, M30 ou H1.\n"
                      "4. Aguarda o resultado.\n\nRISE = indicação de subida; "
                      "FALL = indicação de descida; WAIT = sem confluência suficiente.\n"
                      "Os sinais são experimentais. Usa primeiro uma conta demo.",
             main_keyboard())
    elif command == "/markets":
        try:
            show_markets(chat_id, 0)
        except Exception:
            logging.exception("Erro ao consultar mercados")
            send(chat_id, "Não foi possível consultar os mercados. Tenta novamente.")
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
            send(chat_id, "1. Clica em OBTER SINAL.\n2. Escolhe o índice.\n"
                          "3. Escolhe a temporalidade.\n4. Aguarda a análise.\n\n"
                          "RISE = subida; FALL = descida; WAIT = aguardar. "
                          "Sinais experimentais: testa em demo.", main_keyboard())
        elif data.startswith("markets:"):
            show_markets(chat_id, int(data.split(":", 1)[1]))
        elif data.startswith("market:"):
            show_timeframes(chat_id, data.split(":", 1)[1])
        elif data.startswith("time:"):
            _, symbol, timeframe = data.split(":")
            if timeframe not in TIMEFRAMES:
                send(chat_id, "Temporalidade inválida. Escolhe novamente.", main_keyboard())
                return
            run_analysis(chat_id, symbol, timeframe)
        else:
            send(chat_id, "Opção não reconhecida. Usa o menu principal.", main_keyboard())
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
    # A obrigatoriedade do segredo será activada depois de confirmarmos
    # a variável TELEGRAM_WEBHOOK_SECRET no painel do Render.
    if SECRET and request.headers.get("X-Telegram-Bot-Api-Secret-Token", "") != SECRET:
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
                "allowed_updates": ["message", "edited_message", "callback_query"],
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
