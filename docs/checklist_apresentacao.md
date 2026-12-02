# Checklist do dia da apresentação

A apresentação tem no máximo 10 minutos (passou disso, zero no quesito) e só
um integrante apresenta. A demo ao vivo vale 60% da nota: 35% o fluxo
enriquecido e 25% a orquestração. Tudo roda no projeto de verdade e é puxado
pelo Airflow, que liga as peças na frente do professor. Os slides são o
[entrega/trabalho_final_pdm.html](entrega/trabalho_final_pdm.html), com o conteúdo
detalhado em [apresentacao.md](apresentacao.md).

## Na véspera

- [ ] Escolher o dia da demo: um dia que **nunca** passou pelo job ligado (veja
      `ops_replays`) e que ainda está no bucket ou no INPE (o INPE apaga os
      diários com uns 40 dias).
- [ ] Ensaio geral cronometrado, com a gravação da tela (plano B).

## 1 hora antes

- [ ] Ligar a VM do Airflow: `bash orchestration/infra/vm.sh ligar` (os
      contêineres sobem sozinhos; `vm.sh status` confirma).
- [ ] Abrir o túnel e o Airflow: `bash orchestration/infra/tunel.sh` (deixar o
      terminal aberto) e `http://localhost:8080`.
- [ ] Conferir que as DAGs estão ativas (todas nascem pausadas) e que a
      `focos_saude` rodou nos últimos 15 minutos.
- [ ] Disparar a DAG `focos_ligar_ambiente`: sobe o Dataflow pelo Flex Template
      (leva alguns minutos) e deixa a API com 1 instância mínima.
- [ ] Painel sem cold start: `bash frontend/deploy.sh --min 1` (ou só subir a
      instância mínima do serviço `app-focos-painel`).

## 15 minutos antes

- [ ] Abrir os slides (`docs/entrega/trabalho_final_pdm.html`) no Chrome, com
      internet (as fontes vêm do Google Fonts), em tela cheia (F11), no slide 1.
- [ ] `focos_saude` verde no Airflow e na página **Saúde** do painel.
- [ ] Conferir a API: `python3 api/testar_api.py` (token, paridade, 422 e
      latência).
- [ ] Deixar abertos, um por aba: o Airflow (grafo da `focos_ingestao_diaria`),
      o grafo do job `focos-streaming` no console do Dataflow, os logs da API
      no Cloud Run, o painel na página **Mapa ao vivo**, o BigQuery com
      `sql/demo/10_desempenho_inferencia.sql` e a caixa de entrada do e-mail
      de alerta.

## A demo (10 minutos)

| Minuto | O que mostrar | Critério |
|---|---|---|
| 0 a 3 | Slides: capa, arquitetura integrada, decisões, números e o roteiro da demo (setas ou espaço avançam) | Apresentação (10%) |
| 3 a 4 | Airflow: disparar `focos_ingestao_diaria` com `dia` = o dia escolhido (AAAA-MM-DD) e `teste` = `false`. Mostrar as tarefas: download, checagem do Dataflow e de `ops_replays`, replay | Orquestração (25%) |
| 4 a 5 | Cloud Run Job `job-replay-focos` publicando no Pub/Sub (execução e logs) | Disparo de eventos (35%) |
| 5 a 6 | Grafo do Dataflow com o passo `Inferir` e seus contadores; logs da API recebendo lotes (tamanho do lote e tempo) | Dataflow chamando a API (35%) |
| 6 a 8 | Painel: o mapa enchendo com focos coloridos pela probabilidade; a página **Modelo em produção** com a latência e a taxa de falha. No BigQuery, as colunas novas da Silver (`probabilidade_intenso`, `status_inferencia`, `inferido_em`) | Verificação dos resultados (35%) |
| 8 a 9 | Airflow: `focos_saude` verde; disparar de novo com `simular_falha = true` e mostrar o e-mail `[focos][FALHA]` chegando e a página **Saúde** em vermelho | Monitoramento (25%) |
| 9 a 10 | Folga e o link do GitHub | Limite de tempo |

Consulta para mostrar as colunas novas no BigQuery (troque o dia):

```sql
SELECT id, estado, satelite, probabilidade_intenso, previsto_intenso,
       status_inferencia, inferido_em, latencia_inferencia_ms
FROM `focos.silver_focos_streaming`
WHERE data_deteccao = '2026-10-20'
ORDER BY inferido_em DESC
LIMIT 20;
```

## Logo depois

- [ ] Disparar `focos_desligar_ambiente`: drena o Dataflow e volta a API para 0
      instâncias.
- [ ] Painel de volta a 0 instâncias: `bash frontend/deploy.sh` (sem `--min`).
- [ ] Parar a VM do Airflow: `bash orchestration/infra/vm.sh parar` (com ela
      parada nenhuma DAG roda, nem a ingestão diária).
- [ ] No dia seguinte, conferir em Faturamento > Relatórios que nada ficou
      ligado.

## Plano B

- Vídeo da demo completa, gravado no ensaio geral.
- Painel lendo os dados de teste: `DATASET_TESTE=focos_teste bash frontend/run_local.sh`
  (rodar antes `DATASET_TESTE=focos_teste bash sql/run_sql.sh sql/teste/02_dados_final.sql`
  para renovar os horários).
- Ensaio sem tocar na produção: `focos_ingestao_diaria` com `teste = true`
  publica no tópico de teste, que só o job de teste da Frente A lê
  (`pipeline/template_run.sh --teste`), e grava no `focos_teste`.
- `scripts/demo.py --offline`: chama a API com focos fixos, sem BigQuery.
- Evidências gravadas: `docs/api_evidence.md`, `docs/streaming_evidence.md`,
  `docs/orchestration_evidence.md` e os números de [apresentacao.md](apresentacao.md).
