# MACUMU AI TRADER — Fase 1 + análise de estrutura e FVG

## Publicação
1. Substitua os ficheiros do repositório pelos ficheiros desta pasta.
2. No Render, mantenha o serviço ligado ao mesmo repositório e aguarde o deploy.
3. Preserve as variáveis `TELEGRAM_BOT_TOKEN`, `TELEGRAM_WEBHOOK_SECRET` e `RENDER_EXTERNAL_URL`.
4. Use apenas um worker Gunicorn: a fila/cache são em memória.

## Novidades analíticas
- Estrutura HH/HL e LH/LL com pivôs confirmados (2 velas à esquerda e 2 à direita).
- Detecção de FVG de três velas em velas fechadas.
- Estrutura acrescenta no máximo ±10 pontos brutos e FVG ±5, antes do factor ADX.
- Relatórios individuais e multitemporais passam a mostrar estas leituras.
- Erros HTTP da API Telegram mostram a descrição devolvida, sem expor o token.

## Limitações importantes
Esta é uma estratégia experimental, não validada como preditor de rentabilidade. FVG e estrutura são heurísticas simplificadas; devem ser avaliadas em backtest e conta demo. A confiança técnica não é probabilidade de lucro. Não foram adicionadas garantias de sinal nem removidos critérios WAIT.
