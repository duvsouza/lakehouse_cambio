"""Observabilidade persistida: manifesto da extração, métricas por task e resultados de data quality."""

from __future__ import annotations

from datetime import datetime, timezone

SCHEMA = "cambio.auditoria"

DDL = {
    "extracoes": """
CREATE TABLE IF NOT EXISTS {schema}.extracoes (
  job_run_id STRING, moeda STRING, ano INT, mes INT,
  boletins INT COMMENT 'Boletins recebidos da API no mês',
  hash_conteudo STRING COMMENT 'SHA-256 canônico dos boletins',
  arquivo STRING COMMENT 'Snapshot vigente na landing depois desta extração',
  gravou_snapshot BOOLEAN COMMENT 'true = conteúdo mudou e um snapshot novo foi gravado',
  extraido_em TIMESTAMP
) COMMENT 'Manifesto de cada extração mês a mês: base da reconciliação landing × bronze'""",
    "metricas": """
CREATE TABLE IF NOT EXISTS {schema}.metricas (
  job_run_id STRING, task STRING, moeda STRING, metrica STRING, valor BIGINT, medido_em TIMESTAMP
) COMMENT 'Métricas de volume de cada task, em formato longo'""",
    "dq_resultados": """
CREATE TABLE IF NOT EXISTS {schema}.dq_resultados (
  job_run_id STRING, moeda STRING, regra STRING, descricao STRING,
  violacoes BIGINT, destino STRING COMMENT 'falha_job, remove ou marca', medido_em TIMESTAMP
) COMMENT 'Resultado das regras de data quality em cada execução'""",
    "execucoes": """
CREATE TABLE IF NOT EXISTS {schema}.execucoes (
  job_run_id STRING, task STRING, status STRING, inicio TIMESTAMP, fim TIMESTAMP,
  duracao_s DOUBLE, erro STRING, registrado_em TIMESTAMP
) COMMENT 'Status e duração de cada task do Job, gravados pela task auditoria (run_if ALL_DONE)'""",
}


def garantir_tabelas(spark, schema: str = SCHEMA) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema} COMMENT 'Observabilidade do pipeline'")
    for ddl in DDL.values():
        spark.sql(ddl.format(schema=schema))


def _agora():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def registrar_metricas(spark, job_run_id: str, task: str, moeda: str | None, metricas: dict,
                       schema: str = SCHEMA) -> None:
    linhas = [(job_run_id, task, moeda, k, int(v), _agora()) for k, v in metricas.items()]
    spark.createDataFrame(
        linhas, "job_run_id string, task string, moeda string, metrica string, valor bigint, medido_em timestamp"
    ).write.mode("append").saveAsTable(f"{schema}.metricas")


def registrar_dq(spark, job_run_id: str, moeda: str, resultados: list[tuple[str, str, int, str]],
                 schema: str = SCHEMA) -> None:
    """resultados: (regra, descrição, violações, destino)."""
    linhas = [(job_run_id, moeda, r, d, int(n), dest, _agora()) for r, d, n, dest in resultados]
    spark.createDataFrame(
        linhas,
        "job_run_id string, moeda string, regra string, descricao string, violacoes bigint, "
        "destino string, medido_em timestamp",
    ).write.mode("append").saveAsTable(f"{schema}.dq_resultados")


def registrar_extracoes(spark, linhas: list[tuple], schema: str = SCHEMA) -> None:
    """linhas: (job_run_id, moeda, ano, mes, boletins, hash, arquivo, gravou, extraido_em)."""
    if not linhas:
        return
    spark.createDataFrame(
        linhas,
        "job_run_id string, moeda string, ano int, mes int, boletins int, hash_conteudo string, "
        "arquivo string, gravou_snapshot boolean, extraido_em timestamp",
    ).write.mode("append").saveAsTable(f"{schema}.extracoes")
