# Apresentação: conteúdo dos slides

Base para o PDF da entrega e para os 3 primeiros minutos da apresentação
(4 slides). O roteiro da demo está em [checklist_apresentacao.md](checklist_apresentacao.md).
Os campos marcados com **(a medir)** são preenchidos com os números de cada
peça depois do replay de um dia ponta a ponta.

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
- **Dataflow** valida, limpa, deduplica, agrega em janelas de 1 h e, no passo
  `Inferir`, manda lotes para a **API no Cloud Run**; a previsão volta e é
  gravada junto do foco na Silver.
- **BigQuery** guarda Bronze, Silver e Gold; as views da Gold juntam a previsão
  do streaming e a da reinferência.
- **Airflow** numa VM dispara os Jobs, reprocessa o batch, recupera as falhas
  da API e vigia tudo a cada 15 min, com alerta por e-mail.
- **Streamlit** mostra o mapa ao vivo, os agregados, o modelo e a saúde.

## Slide 3. Decisões

| Decisão | Por quê |
|---|---|
| Lotes de até 200 focos (`/predict/lote`) | Centenas de focos por segundo no replay: uma requisição por foco criaria fila e custo |
| Janelas de 1 h antes do `Inferir` | O lote perde o horário do evento; a previsão por janela sai de uma view |
| Foco com falha da API não é descartado | Entra com `falha_api` e a DAG `focos_reinferencia` recupera depois |
| Modelo exportado para a API | Resposta em memória, sem Vertex AI por requisição; paridade conferida em produção |
| Airflow numa VM, não Cloud Composer | US$ 1,60 por dia contra US$ 10 a 15 |

## Slide 4. Números

| Medida | Valor | Fonte |
|---|---|---|
| ROC AUC do modelo no mês de teste | 0,725 (regressão logística: 0,649) | `docs/model_metrics.md` |
| Paridade em produção: diferença máxima API x `ML.PREDICT` | **(a medir)**; nos dados de teste: 0,00005 em 6.278 focos, nenhuma classe diferente | `sql/demo/09_paridade_producao.sql` |
| Latência ponta a ponta (`publicado_em` até `inferido_em`), p50 e p95 | **(a medir)** | `sql/demo/10_desempenho_inferencia.sql` |
| Latência da API por lote, p50 e p95, e tamanho médio do lote | **(a medir)** | `docs/api_evidence.md`, logs da API |
| Vazão sustentada com 1 worker (focos/s) | **(a medir)** | `sql/demo/10_desempenho_inferencia.sql` |
| Focos com `falha_api` e quantos a reinferência recuperou | **(a medir)** | `sql/demo/10_desempenho_inferencia.sql` |
| Precisão e recall da API no streaming contra o mês de teste (0,183 e 0,649) | **(a medir)** | Página **Modelo em produção** do painel, `sql/demo/08` |
| Custo por dia de cada peça ligada (Dataflow, VM, Cloud Run) | **(a medir)** | Faturamento por SKU |

Para comparar: no Trabalho 2, sem a API no caminho, o replay de 18 dias de uma
vez teve mediana de 824 s entre a publicação e a gravação, porque 1 worker não
dava conta da fila. No Final, o replay da demo tem ritmo controlado e é de um
dia só.
