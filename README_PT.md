# MACUMU AI TRADER — correcção de estabilidade Telegram

Esta versão mantém a lógica de análise, comandos, botões, ligação Deriv, indicadores, estrutura e FVG do ficheiro recebido.

## Alterações
- Worker iniciado também no endpoint do webhook, antes de colocar actualizações na fila.
- Protecção adicional para que uma excepção inesperada não termine o worker.
- Logs explícitos de webhook recebido, tipo de actualização, fila e processamento concluído.
- `/health` apresenta estado do worker, PID, configuração básica e último erro (não revela tokens).
- Preserva o modo de um único worker Gunicorn, necessário para a fila em memória.

## Render
Start command: `gunicorn --workers 1 --threads 4 --timeout 120 bot:app`

Manter no Environment os valores existentes de `TELEGRAM_BOT_TOKEN`, `TELEGRAM_WEBHOOK_SECRET` e `RENDER_EXTERNAL_URL`. Não colocar tokens no código nem nos logs.

Após deploy, abrir `https://SEU-SERVICO.onrender.com/health`. Espera-se HTTP 200 e `worker_alive: true`. Se indicar `telegram_token_configured: false` ou `render_url_configured: false`, corrigir a variável correspondente no Render sem partilhar o valor.

Esta alteração foi verificada por compilação sintáctica e teste local do endpoint. A integração real com Telegram/Deriv depende das variáveis e do deploy no Render.
