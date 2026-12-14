import os
import json
import time
import logging
import urllib.request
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
    found = []
    for item in response.get("active_symbols") or []:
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
                   ("volatility", "boom", "crash", "step", "jump", "drift", "index"))
        )
        if code and is_synthetic:
            found.append((str(code), str(name)))
    unique = {code: name for code, name in found}
    return sorted(unique.items(), key=lambda pair: pair[1].lower())


def get_candle_data(symbol, timeframe):
    granularity = GRANULARITIES[timeframe]
    response = deriv({
        "ticks_history": symbol,
        "count": 150,
        "end": "latest",
        "style": "candles",
        "granularity": granularity,
        "req_id": 102,
    })
    raw = response.get("candles") or []
    now = int(time.time())
    valid, invalid, duplicates, open_count = [], 0, 0, 0
    seen = set()
    for candle in raw:
        try:
            epoch = int(candle["epoch"])
            o = float(candle["open"])
            h = float(candle["high"])
            low = float(candle["low"])
            c = float(candle["close"])
            if not all(map(lambda x: x == x and abs(x) != float("inf"), (o, h, low, c))):
                raise ValueError("OHLC não finito")
            if h < max(o, c, low) or low > min(o, c, h):
                raise ValueError("OHLC inconsistente")
            if epoch in seen:
                duplicates += 1
                continue
            seen.add(epoch)
            if epoch + granularity > now - 2:
                open_count += 1
                continue
            valid.append({"epoch": epoch, "open": o, "high": h, "low": low, "close": c})
        except (KeyError, TypeError, ValueError, OverflowError):
            invalid += 1
    valid.sort(key=lambda x: x["epoch"])
    stats = {
        "received": len(raw), "closed_valid": len(valid), "open_excluded": open_count,
        "invalid": invalid, "duplicates": duplicates, "granularity": granularity,
    }
    return valid, stats


def ema(values, period):
    if len(values) < period:
        raise ValueError("Histórico insuficiente para EMA")
    alpha = 2 / (period + 1)
    result = sum(values[:period]) / period
    for value in values[period:]:
        result = alpha * value + (1 - alpha) * result
    return result


def rsi_wilder(values, period=14):
    if len(values) <= period:
        raise ValueError("Histórico insuficiente para RSI")
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    avg_gain = sum(max(x, 0) for x in changes[:period]) / period
    avg_loss = sum(max(-x, 0) for x in changes[:period]) / period
    for change in changes[period:]:
        avg_gain = (avg_gain * (period - 1) + max(change, 0)) / period
        avg_loss = (avg_loss * (period - 1) + max(-change, 0)) / period
    if avg_loss == 0:
        return 100.0 if avg_gain else 50.0
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def candle_diagnostic(symbol, timeframe):
    candles, stats = get_candle_data(symbol, timeframe)
    lines = [
        f"🔎 DIAGNÓSTICO DE VELAS — {symbol} / {timeframe}",
        f"Velas recebidas: {stats['received']}",
        f"Velas fechadas válidas: {stats['closed_valid']}",
        f"Velas abertas excluídas: {stats['open_excluded']}",
        f"Registos inválidos: {stats['invalid']}",
        f"Duplicados: {stats['duplicates']}",
    ]
    if candles:
        last = candles[-1]
        opened = datetime.fromtimestamp(last["epoch"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        closed = datetime.fromtimestamp(last["epoch"] + stats["granularity"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        lines += [
            "", "Última vela FECHADA:", f"Abertura: {opened}", f"Fecho: {closed}",
            f"Open: {last['open']}", f"High: {last['high']}",
            f"Low: {last['low']}", f"Close: {last['close']}",
        ]
    else:
        lines.append("\nNão foi encontrada nenhuma vela fechada válida.")
    return "\n".join(lines)


def analyse(symbol, timeframe):
    candles, stats = get_candle_data(symbol, timeframe)
    if len(candles) < 40:
        return "WAIT", (
            f"Histórico insuficiente: apenas {len(candles)} velas fechadas válidas. "
            f"Recebidas {stats['received']}; abertas excluídas {stats['open_excluded']}; "
            f"inválidas {stats['invalid']}; duplicadas {stats['duplicates']}."
        )
    closes = [c["close"] for c in candles]
    ema9, ema21 = ema(closes, 9), ema(closes, 21)
    current_rsi = rsi_wilder(closes)
    difference = ((ema9 - ema21) / ema21 * 100) if ema21 else 0
    last = candles[-1]
    candle_direction = "alta" if last["close"] > last["open"] else "baixa" if last["close"] < last["open"] else "neutra"
    if difference > 0.025 and 52 <= current_rsi <= 68:
        decision = "RISE"
    elif difference < -0.025 and 32 <= current_rsi <= 48:
        decision = "FALL"
    else:
        decision = "WAIT"
    explanation = (
        f"Dados: {len(candles)} velas fechadas válidas. Última vela: {candle_direction}. "
        f"EMA9/EMA21: {difference:+.3f}%; RSI Wilder: {current_rsi:.1f}. "
        "Esta etapa é apenas diagnóstico OHLC; os padrões de velas ainda não influenciam a decisão."
    )
    return decision, explanation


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
    keyboard = [[{"text": f"{name} ({code})"[:60], "callback_data": f"market:{code}"}] for code, name in selected]
    navigation = []
    if page > 0:
        navigation.append({"text": "⬅️ Anterior", "callback_data": f"markets:{page-1}"})
    if page < pages - 1:
        navigation.append({"text": "Seguinte ➡️", "callback_data": f"markets:{page+1}"})
    if navigation:
        keyboard.append(navigation)
    keyboard.append([{"text": "🏠 Menu principal", "callback_data": "home"}])
    send(chat_id, f"📈 Escolhe o índice sintético:\nPágina {page+1} de {pages} • {len(available)} mercados encontrados.", keyboard)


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
        send(chat_id, "🤖 MACUMU AI TRADER\n\n"
             f"Mercado: {symbol}\nTemporalidade: {timeframe}\nDecisão: {decision}\n\n"
             f"{explanation}\n\n⚠️ Análise experimental; não é aconselhamento financeiro nem garantia de lucro. Testa em conta demo.",
             [[{"text": "🔄 Novo sinal", "callback_data": "markets:0"}], [{"text": "🏠 Menu principal", "callback_data": "home"}]])
    except Exception as error:
        logging.exception("Falha na análise")
        send(chat_id, "Não foi possível concluir a análise. Detalhe: " + str(error)[:500])


def handle_message(message):
    chat_id = message.get("chat", {}).get("id")
    text = (message.get("text") or "").strip()
    if not chat_id or not text:
        return
    command = text.split()[0].split("@")[0].lower()
    if command == "/start":
        send(chat_id, "🤖 MACUMU AI TRADER\n\nBem-vindo! Escolhe OBTER SINAL para começar.\n\nComando de diagnóstico: /diagnostico R_100 M15", main_keyboard())
    elif command == "/help":
        send(chat_id, "Escolhe OBTER SINAL, selecciona o índice e a temporalidade.\nRISE = subida; FALL = descida; WAIT = aguardar.\n\nPara validar as velas: /diagnostico R_100 M15", main_keyboard())
    elif command == "/markets":
        try:
            show_markets(chat_id, 0)
        except Exception as error:
            logging.exception("Erro ao consultar mercados")
            send(chat_id, "Não foi possível consultar os mercados: " + str(error)[:500])
    elif command in ("/diagnostico", "/diagnóstico"):
        parts = text.split()
        if len(parts) != 3 or parts[2].upper() not in TIMEFRAMES:
            send(chat_id, "Formato correcto: /diagnostico R_100 M15")
            return
        try:
            send(chat_id, candle_diagnostic(parts[1].upper(), parts[2].upper()))
        except Exception as error:
            logging.exception("Erro no diagnóstico OHLC")
            send(chat_id, "Falha no diagnóstico: " + str(error)[:500])
    elif command == "/signals":
        parts = text.split()
        if len(parts) != 3 or parts[2].upper() not in TIMEFRAMES:
            send(chat_id, "Formato: /signals R_100 M1")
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
            send(chat_id, "1. Clica em OBTER SINAL.\n2. Escolhe o índice.\n3. Escolhe a temporalidade.\n4. Aguarda a análise.\n\nRISE = subida; FALL = descida; WAIT = aguardar. Testa em demo.", main_keyboard())
        elif data.startswith("markets:"):
            show_markets(chat_id, int(data.split(":", 1)[1]))
        elif data.startswith("market:"):
            show_timeframes(chat_id, data.split(":", 1)[1])
        elif data.startswith("time:"):
            _, symbol, timeframe = data.split(":")
            if timeframe not in TIMEFRAMES:
                send(chat_id, "Temporalidade inválida.", main_keyboard())
            else:
                run_analysis(chat_id, symbol, timeframe)
        else:
            send(chat_id, "Opção não reconhecida.", main_keyboard())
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
            payload = {"url": PUBLIC.rstrip("/") + "/telegram-webhook", "allowed_updates": ["message", "callback_query"]}
            if SECRET:
                payload["secret_token"] = SECRET
            tg("setWebhook", payload)
            logging.info("Webhook do Telegram registado.")
        except Exception:
            logging.exception("Falha ao registar webhook.")
    else:
        logging.warning("Token Telegram ou URL pública do Render em falta.")


register_webhook()
