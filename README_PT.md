# MACUMU AI TRADER — Telegram (Fase inicial)

## O que esta versão faz
- Responde a `/start` e `/help`.
- Consulta a lista pública de símbolos da Deriv em `/markets`.
- Analisa candles com EMA 9, EMA 21 e RSI 14.
- Pode devolver RISE, FALL ou WAIT nas temporalidades M1, M5, M15, M30 e H1.

## Limitações importantes
Esta é uma primeira versão experimental baseada em indicadores técnicos. **Ainda não é um sistema de Machine Learning treinado**, não foi validada com testes históricos independentes e não mede uma taxa de acerto comprovada. RISE/FALL não são garantias de resultado. Use primeiro numa conta demo e nunca arrisque dinheiro que não pode perder.

## Segurança
- Nunca publique o token do Telegram no código, em capturas de ecrã ou no GitHub.
- Configure-o como variável de ambiente `TELEGRAM_BOT_TOKEN` na plataforma onde executar o bot.
- Se o token for exposto, revogue-o no BotFather e gere outro.

## Executar num computador com Python
1. Instale Python 3.10 ou superior.
2. Extraia o ZIP.
3. Abra o terminal dentro da pasta.
4. Instale dependências: `pip install -r requirements.txt`
5. Configure a variável `TELEGRAM_BOT_TOKEN` com o token obtido no BotFather.
6. Execute: `python bot.py`

O processo tem de permanecer em execução para o bot responder. Fechar o terminal ou desligar o computador interrompe o serviço.

## Comandos
- `/start`
- `/help`
- `/markets`
- `/signals 1HZ100V M1`

O símbolo é apenas um exemplo. Consulte `/markets` para ver os símbolos disponíveis na resposta da Deriv.

## Dados de mercado
Usa o WebSocket público documentado pela Deriv:
`wss://api.derivws.com/trading/v1/options/ws/public`

A consulta de símbolos e candles é pública e não exige token de conta Deriv. Esta aplicação não compra nem vende contratos.
