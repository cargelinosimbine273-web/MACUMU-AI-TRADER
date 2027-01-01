MACUMU AI TRADER — Smart Money V2
Atualizações:
- Classificação de confiança (baixa/média/alta/sem confirmação).
- Limiar de sinal mais exigente (±6).
- WAIT automático quando padrão de vela contradiz a direção.
- Procura de sweep nas três últimas velas fechadas.
- Identificação se os níveis de liquidez são clusters de pivots ou swings isolados.
- Limiar multi-timeframe mais conservador.

Render:
Build: pip install -r requirements.txt
Start: gunicorn --workers 1 --threads 4 --timeout 120 bot:app
Variáveis existentes: TELEGRAM_BOT_TOKEN, TELEGRAM_WEBHOOK_SECRET, RENDER_EXTERNAL_URL.

SMC é uma interpretação heurística de OHLC, não observação de ordens institucionais reais.
Teste em demonstração. Nenhum sinal garante lucro.
