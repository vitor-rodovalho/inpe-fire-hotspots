# Apresentação: conteúdo dos slides

Base dos slides e dos 3 primeiros minutos da apresentação. O roteiro da demo
está em [checklist_apresentacao.md](checklist_apresentacao.md).
A apresentação é o [entrega/trabalho_final_pdm.html](entrega/trabalho_final_pdm.html): uma
versão condensada deste conteúdo, na identidade visual e com as animações do
Trabalho 2, porque o foco é a demo (capa, arquitetura, decisões, números e o
roteiro da demo). Abre no navegador, em tela cheia (F11), com as setas trocando
de slide; as fontes vêm do Google Fonts, então precisa de internet.
Os números vêm das evidências de cada frente (`docs/*_evidence.md`); os do
replay de um dia inteiro em produção entram depois da demo.

## Slide 1. O problema

- Dado um foco de calor detectado por satélite (INPE, dados públicos), qual a
  probabilidade de ele ser **intenso** (FRP acima do percentil 90 da órbita)?
- Só com o que se sabe na hora da detecção: posição, hora, satélite, bioma e
  as variáveis de clima do INPE. O FRP é o que se estima.
- Por que importa: priorizar, entre milhares de focos por dia, os que tendem a
  queimar mais forte.
- Escala: 3,3 milhões de focos no histórico (out/2025 a set/2026) e 1 milhão no
  streaming de outubro.

## Slide 2. Arquitetura integrada

O diagrama do [README](../README.md#arquitetura). Em uma frase por peça:

- **Cloud Run Jobs** baixam o dia do INPE e o publicam foco a foco no Pub/Sub.
- **Dataflow** valida, limpa e deduplica. Daí saem dois ramos: um agrega em
  janelas de 1 h; o outro, no passo `Inferir`, manda lotes de até 200 focos ou
  2 s para a **API no Cloud Run**, e a previsão volta e é gravada junto do foco
  na Silver.
- **BigQuery** guarda Bronze, Silver e Gold; as views da Gold juntam a previsão
  do streaming e a da reinferência.
- **Airflow** numa VM dispara os Jobs, reprocessa o batch, recupera as falhas
  da API e vigia tudo a cada 15 min, com alerta por e-mail.
- **Streamlit** mostra o mapa ao vivo, os agregados, o modelo e a saúde.

## Slide 3. Decisões

| Decisão | Por quê |
|---|---|
| Lotes de até 200 focos ou 2 s (`/predict/lote`) | Centenas de focos por segundo no replay: uma requisição por foco criaria fila e custo |
| Janelas de 1 h num ramo separado do `Inferir` | O lote perde o horário do evento; a previsão por janela sai de uma view (`vw_previsoes_janela`), pela hora da detecção |
| Foco com falha da API não é descartado | Entra com `falha_api` e a DAG `focos_reinferencia` recupera depois |
| Reinferência numa tabela à parte | O BigQuery recusa `UPDATE` no buffer de streaming; a `vw_previsoes` junta as duas fontes |
| Modelo exportado para a API | Resposta em memória, sem Vertex AI por requisição; paridade conferida em produção |
| Airflow numa VM, não Cloud Composer | US$ 1,60 por dia contra US$ 10 a 15 |
| Token só no Secret Manager | Nunca no Git nem como parâmetro de job: Dataflow, Airflow e painel leem o segredo |

## Slide 4. Números

| Medida | Valor | Fonte |
|---|---|---|
| ROC AUC do modelo no mês de teste | 0,725 (regressão logística: 0,649) | `docs/model_metrics.md` |
| Focos com previsão no streaming, com a API real | 1000 de 1000, nenhum `falha_api`; 19 de 19 mensagens inválidas em `streaming_erros` | `docs/streaming_evidence.md` |
| Uma requisição por lote, não por foco | 206 chamadas a `/predict/lote` para 1000 focos (4,9 por lote, a 95 focos/s) | `docs/streaming_evidence.md` |
| Chamada do Dataflow à API, p50 e p95 (os dois em `us-central1`) | 42 ms e 521 ms | `docs/streaming_evidence.md` |
| Da publicação no Pub/Sub até a previsão na Silver, p50 e p95 | 13,8 s e 20,8 s (Trabalho 2, sem a API e com fila: mediana de 824 s) | `docs/streaming_evidence.md` |
| API medida de fora, por proxy no Brasil (mediana) | 311 ms com lotes de 50; 447 ms com lotes de 200 | `docs/api_evidence.md` |
| Paridade API x `ML.PREDICT` | 50 de 50 previsões iguais até a 4ª casa (maior diferença: 0,00005) | `docs/api_evidence.md` |
| Airflow numa VM | US$ 1,60 por dia ligada, contra US$ 10 a 15 do Cloud Composer | `orchestration/README.md` |

Os números do streaming são do teste de 1000 focos de 15/10 no modo teste do
Flex Template (job `focos-streaming-teste`, 1 worker). No replay de um dia
inteiro em produção, `sql/demo/09_paridade_producao.sql` mede a paridade nos
focos do streaming e `sql/demo/10_desempenho_inferencia.sql` mede a latência,
a vazão de 1 worker e os focos com `falha_api` recuperados pela reinferência,
e a página **Modelo em produção** do painel compara precisão e recall com os
do mês de teste (0,183 e 0,649).
