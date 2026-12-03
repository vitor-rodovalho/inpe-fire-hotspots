"""
### focos_reinferencia: previsão para os focos que ficaram sem

Todo dia às 11h UTC. Focos da `silver_focos_streaming` sem previsão, e que
ainda não estão em `inferencias_reprocessadas`, vão para o `POST /predict/lote`
e o resultado entra por `MERGE` por `id` (rodar de novo não duplica). A Silver
nunca recebe `UPDATE`: o BigQuery recusa DML em linhas ainda no buffer de
streaming. A `vw_previsoes` (Frente D) junta as duas fontes com `COALESCE`.

Quem é candidato (`verificar_colunas` escolhe a consulta):

- Silver **com** as colunas de inferência da Frente A (`sql/ops/consultas/02a`):
  `status_inferencia` nulo (gravado antes do Trabalho Final) ou `falha_api`.
- Silver **ainda sem** essas colunas (`sql/ops/consultas/02b`): todo foco, porque nenhum
  tem previsão. É o que recupera os focos dos replays do Trabalho 2.

`satelite_desconhecido` e `entrada_invalida` também são gravados (com a
previsão nula), para não serem reenviados todo dia.

Chamadas em lotes de `REINFERENCIA_TAMANHO_LOTE`, `REINFERENCIA_PARALELO` ao
mesmo tempo, com timeout e novas tentativas só em timeout, 429 e 5xx
(`comum/api_lote.py`). Um lote que falha não derruba os outros: os focos
dele voltam na próxima execução, e `conferir_falhas` avisa por e-mail.

**Parâmetros:** `teste` (lê e grava no `focos_teste`) e `max_focos` (teto por
execução; o padrão é `REINFERENCIA_MAX_FOCOS`).
"""

from comum import api_lote, bigquery, config, gcp, padroes, segredos
from comum.compat import DAG, AirflowException, AirflowSkipException, Param, get_current_context, task

# =============================================================================
# Constantes
# =============================================================================
TABELA_PASSAGEM = "inferencias_reprocessadas_lote"  # Recriada a cada execução, lida pelo sql/ops/consultas/03
TAMANHO_BLOCO = 50_000  # Focos lidos do BigQuery por vez (uns 50 MB de memória)
# =============================================================================

with DAG(
    dag_id="focos_reinferencia",
    schedule="0 11 * * *",
    start_date=padroes.INICIO,
    catchup=False,
    max_active_runs=1,  # A tabela de passagem é uma só
    default_args=padroes.argumentos(tentativas=2, espera_min=5),
    tags=padroes.tags("inferencia", "api"),
    doc_md=__doc__,
    params={
        "teste": Param(False, type="boolean", description="Lê e grava no dataset focos_teste"),
        "max_focos": Param(
            config.inteiro("REINFERENCIA_MAX_FOCOS"), type="integer", minimum=1, description="Teto de focos nesta execução"
        ),
    },
) as dag:

    @task
    def verificar_colunas() -> dict:
        params = get_current_context()["params"]
        teste = bool(params["teste"])
        colunas = bigquery.colunas_inferencia_existem(teste)
        arquivo = "sql/ops/consultas/02a_candidatos_reinferencia.sql" if colunas else "sql/ops/consultas/02b_candidatos_sem_colunas.sql"
        print(f"Colunas de inferência na Silver: {'sim' if colunas else 'não'}; candidatos de {arquivo}")
        return {"teste": teste, "arquivo": arquivo, "max_focos": int(params["max_focos"])}

    @task(retries=1)
    def inferir_e_carregar(plano: dict) -> dict:
        """Lê os candidatos em blocos, manda cada bloco à API e grava na tabela de passagem.

        Em blocos para a memória da VM não depender de quantos focos há (os
        replays do Trabalho 2 têm uns 625 mil). O primeiro bloco recria a
        tabela de passagem; os seguintes acrescentam.
        """
        url, token = gcp.url_api(), segredos.token_api()
        total = {"focos": 0, "gravados": 0, "lotes": 0, "lotes_com_falha": 0, "focos_sem_resposta": 0,
                 "por_status": {}, "primeiro_erro": None}
        blocos = bigquery.consultar_em_blocos(
            plano["arquivo"], {"limite": plano["max_focos"]}, teste=plano["teste"], tamanho=TAMANHO_BLOCO
        )
        for numero, linhas in enumerate(blocos, start=1):
            resultados, resumo = api_lote.inferir(
                linhas,
                url_base=url,
                token=token,
                tamanho_lote=config.inteiro("REINFERENCIA_TAMANHO_LOTE"),
                paralelo=config.inteiro("REINFERENCIA_PARALELO"),
                timeout_s=config.decimal("API_TIMEOUT_S"),
                tentativas=config.inteiro("API_TENTATIVAS"),
            )
            total["gravados"] += bigquery.carregar_linhas(
                TABELA_PASSAGEM, resultados, bigquery.ESQUEMA_INFERENCIAS,
                substituir=total["gravados"] == 0, teste=plano["teste"],
            )
            for chave in ("focos", "lotes", "lotes_com_falha", "focos_sem_resposta"):
                total[chave] += resumo[chave]
            for status, quantidade in resumo["por_status"].items():
                total["por_status"][status] = total["por_status"].get(status, 0) + quantidade
            total["primeiro_erro"] = total["primeiro_erro"] or resumo["primeiro_erro"]
            print(f"Bloco {numero}: {resumo['focos']} focos, {len(resultados)} com resposta")
        print(f"Resumo: {total}")
        return total

    @task
    def mesclar(plano: dict, resumo: dict) -> int | None:
        if not resumo["gravados"]:
            raise AirflowSkipException("Nada a juntar: nenhum foco recebeu resposta nesta execução.")
        afetadas = bigquery.executar("sql/ops/consultas/03_merge_inferencias.sql", teste=plano["teste"])
        print(f"{afetadas} focos novos em inferencias_reprocessadas")
        return afetadas

    @task(retries=0, trigger_rule="none_failed")
    def conferir_falhas(resumo: dict) -> None:
        """Falha (e manda e-mail) se algum lote ficou sem resposta; o que deu certo já foi gravado."""
        if resumo.get("lotes_com_falha"):
            raise AirflowException(
                f"{resumo['lotes_com_falha']} de {resumo['lotes']} lotes ficaram sem resposta "
                f"({resumo['focos_sem_resposta']} focos voltam na próxima execução). "
                f"Primeiro erro: {resumo['primeiro_erro']}"
            )

    plano = verificar_colunas()
    resumo = inferir_e_carregar(plano)
    mesclar(plano, resumo) >> conferir_falhas(resumo)
