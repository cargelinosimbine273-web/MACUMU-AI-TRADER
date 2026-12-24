# MACUMU AI TRADER — Fase 1 (correcção de diagnóstico Telegram)

Pacote preparado para o serviço Render existente. Mantém a lógica de análise Deriv, indicadores, cache e botões; acrescenta registos claros para descobrir por que razão o Telegram não responde e expõe o estado do worker em `/health`.

## Ficheiros
- `bot.py` — aplicação Flask, webhook Telegram, worker e análise Deriv.
- `requirements.txt` — dependências fixadas.
- `render.yaml` — configuração de referência do serviço gratuito Render.

## Variáveis necessárias no Render
Configurar em Environment (não colocar valores no GitHub):
- `TELEGRAM_BOT_TOKEN` — token do BotFather.
- `RENDER_EXTERNAL_URL` — URL pública do serviço Render (por exemplo, `https://macumu-ai-trader.onrender.com`). O Render normalmente fornece esta variável automaticamente nos serviços web.
- `TELEGRAM_WEBHOOK_SECRET` — opcional; se estiver configurada, o webhook valida o cabeçalho secreto.
- `REGISTER_WEBHOOK_ON_START=1`
- `LOG_LEVEL=INFO`

## Comando de arranque
`gunicorn --workers 1 --threads 4 --timeout 120 bot:app`

É obrigatório manter **1 worker** porque a fila, a cache e a deduplicação estão em memória.

## Verificação depois do deploy
1. Abrir `https://macumu-ai-trader.onrender.com/health`.
2. O resultado deve indicar `status: ok`, `worker_alive: true`, `telegram_token_configured: true`, `render_external_url_configured: true` e `webhook_registered: true`.
3. Enviar `/start` ao bot no Telegram.
4. Em Render → Logs, procurar `Webhook recebeu update`, `Worker retirou update`, `Update recebido` e `Mensagem Telegram enviada com sucesso`.

Se o Telegram recusar a mensagem, o log agora mostra o código HTTP e a descrição devolvida pela API, sem expor o token.

## Importante
O Shell mostrado no painel Render não é necessário para este procedimento e não está disponível no plano Free. Não faça upgrade nem introduza comandos no Shell. Este ZIP é para substituir os ficheiros do projecto no repositório e deixar o Render fazer o deploy normal.

Os sinais são experimentais; não representam garantia nem probabilidade de lucro. Testar em conta demo.
