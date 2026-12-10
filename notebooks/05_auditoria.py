# Databricks notebook source
# MAGIC %md
# MAGIC # Auditoria da execução
# MAGIC Última task do Job, com `run_if: ALL_DONE`: roda **mesmo se alguma task falhar** e grava em
# MAGIC `cambio.auditoria.execucoes` o status, a duração e o erro de cada task. Depois mostra a reconciliação ponta a ponta
# MAGIC desta execução: API → landing → bronze → silver → gold.

# COMMAND ----------

dbutils.widgets.text("job_run_id", "manual")
JOB_RUN_ID = dbutils.widgets.get("job_run_id")

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
from cambio import auditoria  # noqa: E402

auditoria.garantir_tabelas(spark)

# COMMAND ----------

from datetime import datetime, timezone

from databricks.sdk import WorkspaceClient


def ts(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).replace(tzinfo=None) if ms else None


if JOB_RUN_ID == "manual":
    dbutils.notebook.exit("Rodando fora do Job: nada a auditar")

run = WorkspaceClient().jobs.get_run(int(JOB_RUN_ID))
agora = datetime.now(timezone.utc).replace(tzinfo=None)
linhas = []
for t in run.tasks or []:
    if t.task_key == "auditoria":
        continue
    st = t.state
    status = (st.result_state.value if st and st.result_state else
              st.life_cycle_state.value if st and st.life_cycle_state else "DESCONHECIDO")
    duracao = (t.end_time - t.start_time) / 1000 if t.start_time and t.end_time else None
    erro = st.state_message if st and status != "SUCCESS" and st.state_message else None
    linhas.append((JOB_RUN_ID, t.task_key, status, ts(t.start_time), ts(t.end_time), duracao, erro, agora))

spark.createDataFrame(
    linhas,
    "job_run_id string, task string, status string, inicio timestamp, fim timestamp, duracao_s double, "
    "erro string, registrado_em timestamp",
).write.mode("append").saveAsTable("cambio.auditoria.execucoes")

display(spark.table("cambio.auditoria.execucoes").where(f"job_run_id = '{JOB_RUN_ID}'").orderBy("inicio"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reconciliação ponta a ponta desta execução

# COMMAND ----------

display(spark.sql(f"""
WITH api AS (
  SELECT moeda, sum(boletins) AS api_landing, sum(CAST(gravou_snapshot AS INT)) AS snapshots_novos
  FROM cambio.auditoria.extracoes WHERE job_run_id = '{JOB_RUN_ID}' GROUP BY moeda
),
m AS (
  SELECT moeda,
         max(CASE WHEN metrica = 'boletins_vigentes' AND task LIKE 'bronze%' THEN valor END) AS bronze,
         max(CASE WHEN metrica = 'linhas_silver'          THEN valor END) AS silver,
         max(CASE WHEN metrica = 'resolvidas_pela_versao' THEN valor END) AS resolvidas_versao,
         max(CASE WHEN metrica = 'rejeitadas'             THEN valor END) AS rejeitadas,
         max(CASE WHEN metrica = 'merge_inseridas'        THEN valor END) AS merge_inseridas,
         max(CASE WHEN metrica = 'merge_atualizadas'      THEN valor END) AS merge_atualizadas,
         max(CASE WHEN metrica = 'segundo_merge_afetadas' THEN valor END) AS segundo_merge
  FROM cambio.auditoria.metricas WHERE job_run_id = '{JOB_RUN_ID}' GROUP BY moeda
)
SELECT m.moeda, api.api_landing, api.snapshots_novos, m.bronze, m.silver, m.resolvidas_versao, m.rejeitadas,
       g.fechamentos_na_silver, g.gold_fechamento_mensal, g.gold_oscilacao_boletins, g.bate AS gold_bate,
       m.merge_inseridas, m.merge_atualizadas, m.segundo_merge
FROM m
LEFT JOIN api USING (moeda)
LEFT JOIN cambio.gold.conferencia_gold_silver g USING (moeda)
WHERE m.moeda IS NOT NULL
ORDER BY m.moeda
"""))

# COMMAND ----------

display(spark.sql(f"""
SELECT moeda, regra, descricao, violacoes, destino
FROM cambio.auditoria.dq_resultados WHERE job_run_id = '{JOB_RUN_ID}' ORDER BY moeda, regra
"""))
