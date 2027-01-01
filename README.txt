MACUMU AI TRADER — pacote de substituição

Ficheiros:
- bot.py: aplicação Flask/Telegram/Deriv com indicadores e camada Smart Money heurística.
- requirements.txt: dependências Python.

Render:
1. Substitua o bot.py actual pelo bot.py deste pacote.
2. Confirme as variáveis de ambiente existentes:
   TELEGRAM_BOT_TOKEN
   TELEGRAM_WEBHOOK_SECRET
   RENDER_EXTERNAL_URL
3. Build command: pip install -r requirements.txt
4. Start command: gunicorn --workers 1 --threads 4 --timeout 120 bot:app

Importante:
- Não coloque tokens no código nem os partilhe no chat.
- O processo usa fila/cache em memória; mantenha 1 worker Gunicorn.
- A camada Smart Money usa aproximações OHLC (liquidez, sweep, BOS/CHoCH,
  OB e premium/discount). Não observa ordens institucionais reais.
- Os sinais não garantem lucro. Teste primeiro em demonstração.
