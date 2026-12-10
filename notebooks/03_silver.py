# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: `cambio.silver.cotacoes`
# MAGIC
# MAGIC **Contrato**
# MAGIC - **Grão:** 1 linha por `moeda` + `data` + `boletim` (`abertura`, `intermediario_1..3`, `fechamento`).
# MAGIC   Exemplo: (`USD`, `2025-04-23`, `fechamento`) → venda 5,6880.
# MAGIC - **Chave do MERGE:** (`moeda`, `data`, `boletim`). A API não tem id.
# MAGIC - **Versão:** (`_extraido_em`, `cotado_em`).
# MAGIC   1. O snapshot da landing extraído mais recentemente vence: uma correção do BC chega como snapshot novo.
# MAGIC   2. Dentro do snapshot, vence o horário mais recente. Caso real: o Fechamento de 23/04/2025 foi publicado às
# MAGIC      13:06:30.416 e de novo às 13:06:30.443.
# MAGIC - **Conteúdo:** `hash_registro` (SHA-256 dos campos do boletim). Só há UPDATE quando o conteúdo mudou, então
# MAGIC   reprocessar não mexe em nada, e uma correção com o **mesmo horário** também é aplicada.
# MAGIC - A lógica está em `src/cambio/silver.py`, a mesma que o Job de testes de aceitação exercita.

# COMMAND ----------

dbutils.widgets.dropdown("moeda", "USD", ["USD", "EUR", "GBP"])
dbutils.widgets.text("job_run_id", "manual")
MOEDA = dbutils.widgets.get("moeda")
JOB_RUN_ID = dbutils.widgets.get("job_run_id")

BRONZE = f"cambio.bronze.ptax_{MOEDA.lower()}_raw"
SILVER = "cambio.silver.cotacoes"
REJEITADAS = "cambio.silver.cotacoes_rejeitadas"
TASK = f"silver_{MOEDA.lower()}"
print(f"{BRONZE} → {SILVER}")

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))

from cambio import auditoria  # noqa: E402
from cambio import silver as sv  # noqa: E402

spark.sql("CREATE SCHEMA IF NOT EXISTS cambio.silver")
spark.sql(sv.ddl_silver(SILVER))
spark.sql(sv.ddl_rejeitadas(REJEITADAS))
auditoria.garantir_tabelas(spark)

# COMMAND ----------

# 1) Snapshot vigente de cada mês → explode → tipos → boletim → hash
from pyspark.sql import functions as F

bronze = spark.table(BRONZE)
vigente = sv.snapshot_vigente(bronze)
linhas = sv.explodir(vigente, MOEDA)

total_bronze = bronze.select(F.sum(F.size("value"))).first()[0]
total_vigente = vigente.select(F.sum(F.size("value"))).first()[0]
total_linhas = linhas.count()
print(f"boletins na bronze (todos os snapshots): {total_bronze} | no snapshot vigente: {total_vigente} "
      f"| após explode: {total_linhas}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Decisão de escopo
# MAGIC Dia normal = 5 boletins. Em 2025 há dias com menos (05/03 Quarta de Cinzas: 3; 24/12: 3; 31/12: 2) e um com 6
# MAGIC (23/04, Fechamento republicado). **Decisão: os dias curtos ficam na Silver** (são pregões reais com menos
# MAGIC boletins), e o Fechamento repetido vira uma linha (a versão mais recente). Nada é filtrado por tipo de boletim.
# MAGIC A Gold de oscilação mostra quantos dias incompletos entraram em cada mês.

# COMMAND ----------

display(linhas.groupBy("boletim").count().orderBy("boletim"))
display(linhas.groupBy("data").count().where("count <> 5").orderBy("data").withColumnRenamed("count", "boletins_no_dia"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data quality
# MAGIC Regras escritas a partir do dado observado em 2025 (USD, EUR, GBP). Os conflitos de chave são medidos **na entrada**,
# MAGIC antes da deduplicação.
# MAGIC
# MAGIC | # | Regra | Observado em 2025 | Destino das linhas que violam |
# MAGIC |---|---|---|---|
# MAGIC | R1a | Chave (`moeda`, `data`, `boletim`, `cotado_em`) sem nulo | 0 | **O Job falha.** Sem chave, não há MERGE correto |
# MAGIC | R1b | Chave repetida na entrada | 1 por moeda (Fechamento de 23/04) | **Resolvida pela versão.** Fica a mais recente; contagem registrada |
# MAGIC | R2 | `cotacao_compra` > 0 e `cotacao_venda` ≥ `cotacao_compra` | 0 | **Sai da Silver** e vai para `cambio.silver.cotacoes_rejeitadas` |
# MAGIC | R3 | `data` não está no futuro nem cai em sábado/domingo | 0 | **Fica com marca** `data_invalida` em `dq_alerta` |
# MAGIC | R4 | Venda varia até 5% em relação ao mesmo boletim do dia útil anterior (máximo observado: EUR 4,05%, USD 3,59%, GBP 3,07%) | 0 | **Fica com marca** `salto_maior_5pct` (pode ser real, precisa de olho humano) |
# MAGIC
# MAGIC O resultado de cada regra fica gravado por execução em `cambio.auditoria.dq_resultados`.

# COMMAND ----------

r1a = sv.contar_chave_nula(linhas)
r1b = sv.contar_conflitos(linhas)
if r1a:
    auditoria.registrar_dq(spark, JOB_RUN_ID, MOEDA, [("R1a", "chave nula", r1a, "falha_job")])
    raise ValueError(f"R1a violada: {r1a} linhas com chave nula. O Job para aqui de propósito.")

dedup = sv.deduplicar(linhas)
assert dedup.groupBy(*sv.CHAVE).count().where("count > 1").count() == 0, "deduplicação não garantiu o grão"

validas, rejeitadas = sv.separar_rejeitadas(dedup)
marcada = sv.marcar_alertas(validas)
r2 = rejeitadas.count()
r3 = marcada.where("_r3").count()
r4 = marcada.where("_r4").count()

placar = [
    ("R1a", "chave (moeda, data, boletim, cotado_em) nula", r1a, "falha_job"),
    ("R1b", "chave repetida na entrada, resolvida pela versão", r1b, "resolve_versao"),
    ("R2", "cotacao_compra <= 0 ou venda < compra", r2, "remove"),
    ("R3", "data no futuro ou em fim de semana", r3, "marca"),
    ("R4", "venda varia > 5% vs. mesmo boletim do dia útil anterior", r4, "marca"),
]
for regra, desc, n, destino in placar:
    print(f"{regra:<4} {n:>5}  {destino:<15} {desc}")
auditoria.registrar_dq(spark, JOB_RUN_ID, MOEDA, placar)

rejeitadas_novas = sv.gravar_rejeitadas(spark, rejeitadas, REJEITADAS, JOB_RUN_ID) if r2 else 0
origem = marcada.drop("_r3", "_r4").withColumn("_atualizado_na_silver", F.current_timestamp())

# COMMAND ----------

# 2) MERGE por chave com condição de versão (sv.merge_silver)
primeiro = sv.merge_silver(spark, origem, SILVER, MOEDA)
print(primeiro)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Idempotência: o segundo MERGE não pode mexer em nada
# MAGIC Mesmo dado, mesma versão, mesmo hash: nenhuma linha inserida nem atualizada.

# COMMAND ----------

segundo = sv.merge_silver(spark, origem, SILVER, MOEDA)
print(segundo)
assert segundo["num_affected_rows"] == 0, "O segundo MERGE mexeu em linhas: o MERGE não é idempotente"
print("OK: segundo MERGE com 0 linhas afetadas")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Conferência Silver × Bronze (condição de sucesso)
# MAGIC `boletins do snapshot vigente = linhas na Silver + resolvidas pela versão + rejeitadas (R2)`

# COMMAND ----------

na_silver = spark.table(SILVER).where(f"moeda = '{MOEDA}'").count()
resolvidas = total_linhas - dedup.count()
print(f"vigente {total_vigente} = silver {na_silver} + resolvidas pela versão {resolvidas} + rejeitadas {r2}")
assert total_vigente == na_silver + resolvidas + r2, "Silver não fecha com a Bronze"

auditoria.registrar_metricas(spark, JOB_RUN_ID, TASK, MOEDA, {
    "boletins_bronze": total_bronze,
    "boletins_vigentes": total_vigente,
    "resolvidas_pela_versao": resolvidas,
    "rejeitadas": r2,
    "rejeitadas_novas": rejeitadas_novas,
    "merge_inseridas": primeiro["num_inserted_rows"],
    "merge_atualizadas": primeiro["num_updated_rows"],
    "segundo_merge_afetadas": segundo["num_affected_rows"],
    "linhas_silver": na_silver,
})

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT moeda, count(*) AS linhas, count(DISTINCT data) AS dias, count_if(dq_alerta IS NOT NULL) AS com_alerta,
# MAGIC        min(data) AS de, max(data) AS ate
# MAGIC FROM cambio.silver.cotacoes
# MAGIC GROUP BY moeda
# MAGIC ORDER BY moeda
