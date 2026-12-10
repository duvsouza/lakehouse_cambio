# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: `cambio.silver.cotacoes`
# MAGIC
# MAGIC **Contrato**
# MAGIC - **Grão:** 1 linha por `moeda` + `data` + `boletim` (`abertura`, `intermediario_1..3`, `fechamento`).
# MAGIC - **Chave do MERGE:** (`moeda`, `data`, `boletim`).
# MAGIC - **Versão:** `cotado_em` (o `dataHoraCotacao` da API). A API não tem campo de "última atualização", mas quando o
# MAGIC   BC republica um boletim ele volta com horário mais recente (caso real: Fechamento de 23/04/2025 publicado às
# MAGIC   13:06:30.416 e de novo às 13:06:30.443). Então o boletim mais recente vence.
# MAGIC - Uma tabela para todas as moedas (coluna `moeda`); o notebook processa **uma moeda por vez** (widget).

# COMMAND ----------

dbutils.widgets.dropdown("moeda", "USD", ["USD", "EUR", "GBP"])
MOEDA = dbutils.widgets.get("moeda")

BRONZE = f"cambio.bronze.ptax_{MOEDA.lower()}_raw"
SILVER = "cambio.silver.cotacoes"
print(f"{BRONZE} → {SILVER}")

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS cambio.silver")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  moeda                 STRING        NOT NULL COMMENT 'Símbolo da moeda (USD, EUR, GBP): a fatia da API',
  data                  DATE          NOT NULL COMMENT 'Dia do boletim',
  boletim               STRING        NOT NULL COMMENT 'abertura, intermediario_1, intermediario_2, intermediario_3 ou fechamento',
  tipo_boletim          STRING                 COMMENT 'tipoBoletim como veio da API',
  cotado_em             TIMESTAMP     NOT NULL COMMENT 'dataHoraCotacao (horário de Brasília). É a versão usada no MERGE',
  cotacao_compra        DECIMAL(12,6)          COMMENT 'Reais por 1 unidade da moeda, compra',
  cotacao_venda         DECIMAL(12,6)          COMMENT 'Reais por 1 unidade da moeda, venda',
  paridade_compra       DECIMAL(12,6)          COMMENT 'Unidades da moeda por 1 dólar, compra (USD = 1)',
  paridade_venda        DECIMAL(12,6)          COMMENT 'Unidades da moeda por 1 dólar, venda (USD = 1)',
  dq_alerta             STRING                 COMMENT 'NULL = passou nas regras de marca; senão, as regras violadas separadas por vírgula',
  _arquivo_origem       STRING                 COMMENT 'Arquivo da landing de onde veio a linha',
  _atualizado_na_silver TIMESTAMP              COMMENT 'Quando a linha foi inserida/atualizada pelo MERGE',
  CONSTRAINT cotacoes_pk PRIMARY KEY (moeda, data, boletim)
)
COMMENT 'Boletins PTAX do Banco Central, um por moeda, dia e boletim'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
COLUNAS = spark.table(SILVER).columns

# COMMAND ----------

# 1) Explode, tipos e nomes
from pyspark.sql import Window
from pyspark.sql import functions as F

dec = "decimal(12,6)"
bronze = spark.table(BRONZE)
total_bronze = bronze.select(F.sum(F.size("value"))).first()[0]

tipo = (
    F.when(F.col("tipo_boletim") == "Abertura", "abertura")
    .when(F.col("tipo_boletim") == "Fechamento", "fechamento")
    .when(F.col("tipo_boletim").startswith("Intermedi"), "intermediario")
)

linhas = (
    bronze.select(F.explode("value").alias("v"), F.col("_source_file").alias("_arquivo_origem"))
    .select(
        F.lit(MOEDA).alias("moeda"),
        F.to_timestamp("v.dataHoraCotacao").alias("cotado_em"),
        F.col("v.tipoBoletim").alias("tipo_boletim"),
        F.col("v.cotacaoCompra").cast(dec).alias("cotacao_compra"),
        F.col("v.cotacaoVenda").cast(dec).alias("cotacao_venda"),
        F.col("v.paridadeCompra").cast(dec).alias("paridade_compra"),
        F.col("v.paridadeVenda").cast(dec).alias("paridade_venda"),
        "_arquivo_origem",
    )
    .withColumn("data", F.to_date("cotado_em"))
    .withColumn("_tipo", tipo)
)

# Intermediários são numerados pela ordem do horário no dia
ordem = Window.partitionBy("moeda", "data", "_tipo").orderBy("cotado_em")
linhas = linhas.withColumn(
    "boletim",
    F.when(F.col("_tipo") == "intermediario", F.concat(F.lit("intermediario_"), F.row_number().over(ordem)))
    .otherwise(F.col("_tipo")),
).drop("_tipo")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Decisão de escopo
# MAGIC Dia normal = 5 boletins. Em 2025 há dias com menos (05/03 Quarta de Cinzas: 3; 24/12: 3; 31/12: 2) e um com 6
# MAGIC (23/04, Fechamento republicado). **Decisão: os dias curtos ficam na Silver** (são pregões reais com menos boletins),
# MAGIC e o Fechamento repetido vira uma linha só (a versão mais recente). Nada é filtrado por tipo de boletim.

# COMMAND ----------

display(linhas.groupBy("boletim").count().orderBy("boletim"))
display(
    linhas.groupBy("data").count().where("count <> 5").orderBy("data")
    .withColumnRenamed("count", "boletins_no_dia")
)

# COMMAND ----------

# 2) Deduplicação no grão: o boletim mais recente vence
versao = Window.partitionBy("moeda", "data", "boletim").orderBy(
    F.col("cotado_em").desc(), F.col("_arquivo_origem").desc()
)
dedup = linhas.withColumn("_rn", F.row_number().over(versao)).where("_rn = 1").drop("_rn")
total_linhas, total_dedup = linhas.count(), dedup.count()
print(f"boletins na bronze: {total_bronze} | após explode: {total_linhas} | após dedup: {total_dedup} "
      f"| removidos pela versão: {total_linhas - total_dedup}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data quality
# MAGIC Regras escritas a partir do dado observado em 2025 (USD, EUR, GBP):
# MAGIC
# MAGIC | # | Regra | Observado | Destino das linhas que violam |
# MAGIC |---|---|---|---|
# MAGIC | R1 | Chave (`moeda`, `data`, `boletim`, `cotado_em`) sem nulo e sem repetição | 0 | **O Job falha.** Chave quebrada torna o MERGE errado |
# MAGIC | R2 | `cotacao_compra` > 0 e `cotacao_venda` ≥ `cotacao_compra` | 0 | **Saem da Silver.** Cotação impossível |
# MAGIC | R3 | `data` não está no futuro nem cai em sábado/domingo | 0 | **Ficam com marca** `data_invalida` |
# MAGIC | R4 | Venda varia até 5% em relação ao mesmo boletim do dia útil anterior (maiores variações observadas em 2025: EUR 4,05%, USD 3,59%, GBP 3,07%) | 0 | **Ficam com marca** `salto_maior_5pct` (pode ser real, precisa de olho humano) |

# COMMAND ----------

# R1: chave
r1_nulos = dedup.where("moeda IS NULL OR data IS NULL OR boletim IS NULL OR cotado_em IS NULL").count()
r1_repetidos = dedup.groupBy("moeda", "data", "boletim").count().where("count > 1").count()

# R2: valores impossíveis
r2_cond = "cotacao_compra > 0 AND cotacao_venda >= cotacao_compra"
r2_viola = dedup.where(f"NOT ({r2_cond}) OR cotacao_compra IS NULL OR cotacao_venda IS NULL")

# R3 e R4: marcas
anterior = Window.partitionBy("moeda", "boletim").orderBy("data")
var_pct = F.abs(F.col("cotacao_venda") / F.lag("cotacao_venda").over(anterior) - 1) * 100
marcada = (
    dedup.where(r2_cond)
    .withColumn("_r3", (F.col("data") > F.current_date()) | F.dayofweek("data").isin(1, 7))
    .withColumn("_r4", F.coalesce(var_pct > 5, F.lit(False)))
    .withColumn(
        "dq_alerta",
        F.concat_ws(",", F.when(F.col("_r3"), "data_invalida"), F.when(F.col("_r4"), "salto_maior_5pct")),
    )
    .withColumn("dq_alerta", F.when(F.col("dq_alerta") == "", None).otherwise(F.col("dq_alerta")))
)

placar = {
    "R1 chave nula": r1_nulos,
    "R1 chave repetida": r1_repetidos,
    "R2 valor impossível (sai)": r2_viola.count(),
    "R3 data inválida (marca)": marcada.where("_r3").count(),
    "R4 salto > 5% (marca)": marcada.where("_r4").count(),
}
for regra, n in placar.items():
    print(f"{regra:<28} {n}")

if r1_nulos or r1_repetidos:
    raise ValueError("R1 violada: chave nula ou repetida. O Job para aqui de propósito.")
if placar["R2 valor impossível (sai)"]:
    display(r2_viola)

origem = (
    marcada.drop("_r3", "_r4")
    .withColumn("_atualizado_na_silver", F.current_timestamp())
    .select(*COLUNAS)  # erro de contrato aparece aqui, não no MERGE
)

# COMMAND ----------

# 3) MERGE por chave com condição de versão
MERGE = f"""
MERGE INTO {SILVER} AS t
USING origem AS s
  ON t.moeda = '{MOEDA}' AND t.moeda = s.moeda AND t.data = s.data AND t.boletim = s.boletim
WHEN MATCHED AND s.cotado_em > t.cotado_em THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""
origem.createOrReplaceTempView("origem")
display(spark.sql(MERGE))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Idempotência: o segundo MERGE não pode mexer em nada
# MAGIC Mesmo dado, mesma versão: nenhuma linha é inserida nem atualizada.

# COMMAND ----------

segundo = spark.sql(MERGE).first()
print(segundo.asDict())
assert segundo["num_affected_rows"] == 0, "O segundo MERGE mexeu em linhas: o MERGE não é idempotente"
print("OK: segundo MERGE com 0 linhas afetadas")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Conferência Silver × Bronze

# COMMAND ----------

na_silver = spark.table(SILVER).where(f"moeda = '{MOEDA}'").count()
removidas = (total_linhas - total_dedup) + placar["R2 valor impossível (sai)"]
print(f"bronze {total_bronze} = silver {na_silver} + removidas {removidas} "
      f"(versão: {total_linhas - total_dedup}, R2: {placar['R2 valor impossível (sai)']})")
assert total_bronze == na_silver + removidas, "Silver não fecha com a Bronze"

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT moeda, count(*) AS linhas, count(DISTINCT data) AS dias, count_if(dq_alerta IS NOT NULL) AS com_alerta,
# MAGIC        min(data) AS de, max(data) AS ate
# MAGIC FROM cambio.silver.cotacoes
# MAGIC GROUP BY moeda
# MAGIC ORDER BY moeda
