"""Transformações Bronze → Silver. Usadas pelo notebook 03_silver e pelos testes de aceitação.

Versão de um boletim = (_extraido_em, cotado_em):
  1. o snapshot extraído mais recentemente vence (correção do BC chega como snapshot novo);
  2. dentro do mesmo snapshot, o boletim com horário mais recente vence (Fechamento republicado em 23/04/2025).
`hash_registro` identifica o conteúdo: só há UPDATE quando o conteúdo mudou, então reprocessar não mexe em nada.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

DEC = "decimal(12,6)"
CHAVE = ["moeda", "data", "boletim"]

COLUNAS_SILVER = [
    "moeda", "data", "boletim", "tipo_boletim", "cotado_em",
    "cotacao_compra", "cotacao_venda", "paridade_compra", "paridade_venda",
    "hash_registro", "dq_alerta", "_extraido_em", "_arquivo_origem", "_atualizado_na_silver",
]


def snapshot_vigente(bronze: DataFrame) -> DataFrame:
    """Fica só com o snapshot mais recente de cada mês. Snapshots antigos continuam na Bronze (histórico),
    mas não competem na Silver, o que também evita renumerar intermediários com arquivos misturados."""
    arquivo = F.regexp_extract("_source_file", r"([^/]+)$", 1)
    mais_recente = Window.partitionBy("ano", "mes").orderBy(F.col("_arquivo").desc())
    return (
        bronze.withColumn("_arquivo", arquivo)
        .withColumn("_rank", F.dense_rank().over(mais_recente))
        .where("_rank = 1")
        .drop("_rank")
        .withColumn("_extraido_em", F.to_timestamp(F.substring("_arquivo", 1, 16), "yyyyMMdd'T'HHmmss'Z'"))
    )


def explodir(snapshots: DataFrame, moeda: str) -> DataFrame:
    """1 linha por boletim, tipada, com o boletim identificado e o hash do conteúdo."""
    tipo = (
        F.when(F.col("tipo_boletim") == "Abertura", "abertura")
        .when(F.col("tipo_boletim") == "Fechamento", "fechamento")
        .when(F.col("tipo_boletim").startswith("Intermedi"), "intermediario")
    )
    linhas = (
        snapshots.select(
            F.explode("value").alias("v"),
            F.col("_source_file").alias("_arquivo_origem"),
            "_extraido_em",
        )
        .select(
            F.lit(moeda).alias("moeda"),
            F.to_timestamp("v.dataHoraCotacao").alias("cotado_em"),
            F.col("v.tipoBoletim").alias("tipo_boletim"),
            F.col("v.cotacaoCompra").cast(DEC).alias("cotacao_compra"),
            F.col("v.cotacaoVenda").cast(DEC).alias("cotacao_venda"),
            F.col("v.paridadeCompra").cast(DEC).alias("paridade_compra"),
            F.col("v.paridadeVenda").cast(DEC).alias("paridade_venda"),
            "_arquivo_origem",
            "_extraido_em",
        )
        .withColumn("data", F.to_date("cotado_em"))
        .withColumn("_tipo", tipo)
    )
    # Intermediários numerados pela ordem do horário dentro do dia (um snapshot por mês, então a ordem é estável)
    ordem = Window.partitionBy("moeda", "data", "_tipo").orderBy("cotado_em")
    return (
        linhas.withColumn(
            "boletim",
            F.when(F.col("_tipo") == "intermediario", F.concat(F.lit("intermediario_"), F.row_number().over(ordem)))
            .otherwise(F.col("_tipo")),
        )
        .drop("_tipo")
        .withColumn(
            "hash_registro",
            F.sha2(
                F.concat_ws(
                    "|", "tipo_boletim", F.col("cotado_em").cast("string"), "cotacao_compra", "cotacao_venda",
                    "paridade_compra", "paridade_venda",
                ),
                256,
            ),
        )
    )


def contar_chave_nula(linhas: DataFrame) -> int:
    return linhas.where("moeda IS NULL OR data IS NULL OR boletim IS NULL OR cotado_em IS NULL").count()


def contar_conflitos(linhas: DataFrame) -> int:
    """Chaves que chegam mais de uma vez NA ENTRADA (antes da deduplicação)."""
    return linhas.groupBy(*CHAVE).count().where("count > 1").count()


def deduplicar(linhas: DataFrame) -> DataFrame:
    """Uma linha por chave: snapshot mais recente, depois horário mais recente, depois hash (desempate estável)."""
    versao = Window.partitionBy(*CHAVE).orderBy(
        F.col("_extraido_em").desc(), F.col("cotado_em").desc(), F.col("hash_registro").desc()
    )
    return linhas.withColumn("_rn", F.row_number().over(versao)).where("_rn = 1").drop("_rn")


COND_R2 = "cotacao_compra > 0 AND cotacao_venda >= cotacao_compra"


def separar_rejeitadas(dedup: DataFrame) -> tuple[DataFrame, DataFrame]:
    """R2: cotação impossível sai da Silver e vai para a tabela de rejeitadas."""
    rejeitadas = dedup.where(f"NOT ({COND_R2}) OR cotacao_compra IS NULL OR cotacao_venda IS NULL")
    return dedup.where(COND_R2), rejeitadas.withColumn("regra", F.lit("R2_cotacao_impossivel"))


def marcar_alertas(validas: DataFrame, limite_salto_pct: float = 5.0) -> DataFrame:
    """R3 (data inválida) e R4 (salto > limite vs. o mesmo boletim do dia útil anterior) ficam marcadas em dq_alerta."""
    anterior = Window.partitionBy("moeda", "boletim").orderBy("data")
    variacao = F.abs(F.col("cotacao_venda") / F.lag("cotacao_venda").over(anterior) - 1) * 100
    marcada = (
        validas.withColumn("_r3", (F.col("data") > F.current_date()) | F.dayofweek("data").isin(1, 7))
        .withColumn("_r4", F.coalesce(variacao > limite_salto_pct, F.lit(False)))
        .withColumn(
            "dq_alerta",
            F.concat_ws(",", F.when(F.col("_r3"), "data_invalida"), F.when(F.col("_r4"), "salto_maior_5pct")),
        )
        .withColumn("dq_alerta", F.when(F.col("dq_alerta") == "", None).otherwise(F.col("dq_alerta")))
    )
    return marcada


def merge_silver(spark, origem: DataFrame, tabela: str, moeda: str) -> dict:
    """MERGE por chave com condição de versão. Devolve as métricas (num_inserted_rows, num_updated_rows, ...)."""
    view = f"origem_silver_{moeda.lower()}"
    origem.select(*COLUNAS_SILVER).createOrReplaceTempView(view)
    sql = f"""
    MERGE INTO {tabela} AS t
    USING {view} AS s
      ON t.moeda = '{moeda}' AND t.moeda = s.moeda AND t.data = s.data AND t.boletim = s.boletim
    WHEN MATCHED AND s.hash_registro <> t.hash_registro
                 AND (s._extraido_em > t._extraido_em
                      OR (s._extraido_em = t._extraido_em AND s.cotado_em >= t.cotado_em))
      THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """
    return spark.sql(sql).first().asDict()


def ddl_silver(tabela: str) -> str:
    return f"""
CREATE TABLE IF NOT EXISTS {tabela} (
  moeda                 STRING        NOT NULL COMMENT 'Símbolo da moeda (USD, EUR, GBP): a fatia da API',
  data                  DATE          NOT NULL COMMENT 'Dia do boletim',
  boletim               STRING        NOT NULL COMMENT 'abertura, intermediario_1..3 ou fechamento',
  tipo_boletim          STRING                 COMMENT 'tipoBoletim como veio da API',
  cotado_em             TIMESTAMP     NOT NULL COMMENT 'dataHoraCotacao (horário de Brasília); 2º critério de versão',
  cotacao_compra        DECIMAL(12,6)          COMMENT 'Reais por 1 unidade da moeda, compra',
  cotacao_venda         DECIMAL(12,6)          COMMENT 'Reais por 1 unidade da moeda, venda',
  paridade_compra       DECIMAL(12,6)          COMMENT 'Unidades da moeda por 1 dólar, compra (USD = 1)',
  paridade_venda        DECIMAL(12,6)          COMMENT 'Unidades da moeda por 1 dólar, venda (USD = 1)',
  hash_registro         STRING                 COMMENT 'SHA-256 do conteúdo do boletim: só há UPDATE quando muda',
  dq_alerta             STRING                 COMMENT 'NULL = passou nas regras de marca; senão as regras violadas',
  _extraido_em          TIMESTAMP              COMMENT 'Horário (UTC) do snapshot da landing; 1º critério de versão',
  _arquivo_origem       STRING                 COMMENT 'Snapshot da landing de onde veio a linha',
  _atualizado_na_silver TIMESTAMP              COMMENT 'Quando a linha foi inserida/atualizada pelo MERGE',
  CONSTRAINT {tabela.split('.')[-1]}_pk PRIMARY KEY (moeda, data, boletim)
)
COMMENT 'Boletins PTAX do Banco Central: uma linha por moeda, dia e boletim'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
"""


def ddl_rejeitadas(tabela: str) -> str:
    return f"""
CREATE TABLE IF NOT EXISTS {tabela} (
  moeda STRING, data DATE, boletim STRING, cotado_em TIMESTAMP,
  cotacao_compra DECIMAL(12,6), cotacao_venda DECIMAL(12,6),
  regra STRING COMMENT 'Regra de data quality violada',
  hash_registro STRING, _arquivo_origem STRING,
  _rejeitado_em TIMESTAMP, job_run_id STRING
)
COMMENT 'Boletins que saíram da Silver por violar uma regra de remoção (R2)'
"""


def gravar_rejeitadas(spark, rejeitadas: DataFrame, tabela: str, job_run_id: str) -> int:
    """Insere só rejeições novas (mesma chave + regra + conteúdo não entra duas vezes)."""
    view = "rejeitadas_novas"
    (
        rejeitadas.withColumn("_rejeitado_em", F.current_timestamp())
        .withColumn("job_run_id", F.lit(job_run_id))
        .select("moeda", "data", "boletim", "cotado_em", "cotacao_compra", "cotacao_venda", "regra",
                "hash_registro", "_arquivo_origem", "_rejeitado_em", "job_run_id")
        .createOrReplaceTempView(view)
    )
    m = spark.sql(f"""
    MERGE INTO {tabela} t USING {view} s
      ON t.moeda = s.moeda AND t.data = s.data AND t.boletim = s.boletim AND t.regra = s.regra
         AND t.hash_registro = s.hash_registro
    WHEN NOT MATCHED THEN INSERT *
    """).first()
    return int(m["num_inserted_rows"])
