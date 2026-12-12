MACUMU AI TRADER — Render / Telegram

Render:
Build Command: pip install -r requirements.txt
Start Command: gunicorn bot:app

Environment Variables:
TELEGRAM_BOT_TOKEN = token privado do BotFather
TELEGRAM_WEBHOOK_SECRET = segredo aleatório de 32–64 caracteres (letras/números)
RENDER_EXTERNAL_URL é fornecido automaticamente pelo Render.

Comandos Telegram: /start, /help, /markets, /signals SYMBOL M1
Temporalidades: M1, M5, M15, M30, H1.

Esta versão usa EMA 9, EMA 21 e RSI 14. Não contém ainda Machine Learning treinado nem taxa de acerto validada. Não executa operações. Sinais não garantem lucro; testar em conta demo.

O serviço gratuito do Render suspende Web Services após 15 minutos sem tráfego recebido e pode demorar cerca de um minuto a reactivar. Não garante funcionamento 24/7. Consulte https://render.com/docs/free.
