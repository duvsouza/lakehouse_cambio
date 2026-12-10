# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze única: PTAX do Banco Central → landing → bronze
# MAGIC
# MAGIC **Um** notebook para todas as moedas. A fatia da API é a **moeda** (widget `moeda`); a pasta da landing,
# MAGIC o checkpoint e a tabela saem dela.
# MAGIC
# MAGIC | moeda | landing | tabela |
# MAGIC |---|---|---|
# MAGIC | USD | `/Volumes/cambio/bronze/landing/ptax/USD/ano=2025/mes=MM/<extraido_em>_<hash>.json` | `cambio.bronze.ptax_usd_raw` |
# MAGIC
# MAGIC **Landing com snapshots imutáveis.** O Auto Loader nunca relê um arquivo que já leu. Se a extração sobrescrevesse
# MAGIC `mes=MM.json`, uma correção do BC ficaria só na landing. Por isso cada extração calcula o hash dos boletins do
# MAGIC mês e só grava um arquivo **novo** se o conteúdo mudou. Reexecutar sem mudança não cria arquivo (idempotente),
# MAGIC e uma correção vira um snapshot novo, que a Silver passa a usar.

# COMMAND ----------

# 1) Parâmetros
MOEDAS = ["USD", "EUR", "GBP"]

dbutils.widgets.dropdown("moeda", "USD", MOEDAS)
dbutils.widgets.text("ano", "2025")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])
dbutils.widgets.text("job_run_id", "manual")

MOEDA = dbutils.widgets.get("moeda")
ANO = int(dbutils.widgets.get("ano"))
EXTRAIR = dbutils.widgets.get("extrair") == "sim"
JOB_RUN_ID = dbutils.widgets.get("job_run_id")

TOPICO = "ptax"
LANDING = f"/Volumes/cambio/bronze/landing/{TOPICO}/{MOEDA}"
CKPT = f"/Volumes/cambio/bronze/checkpoints/{TOPICO}/{MOEDA}"
TABELA = f"cambio.bronze.{TOPICO}_{MOEDA.lower()}_raw"
TASK = f"bronze_{MOEDA.lower()}"

print(f"moeda={MOEDA} ano={ANO} extrair={EXTRAIR} job_run_id={JOB_RUN_ID}")
print(f"landing={LANDING}\ncheckpoint={CKPT}\ntabela={TABELA}")

# COMMAND ----------

# 2) Código compartilhado (src/cambio) e estrutura
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))

from cambio import auditoria, extracao  # noqa: E402

spark.sql("CREATE CATALOG IF NOT EXISTS cambio")
spark.sql("CREATE SCHEMA IF NOT EXISTS cambio.bronze")
spark.sql("CREATE VOLUME IF NOT EXISTS cambio.bronze.landing")
spark.sql("CREATE VOLUME IF NOT EXISTS cambio.bronze.checkpoints")
auditoria.garantir_tabelas(spark)

# COMMAND ----------

# 3) Extração: API → landing. Retry em 429/5xx (extracao.chamar), conferência antes de gravar
#    (extracao.validar_resposta) e snapshot novo só quando o hash muda (extracao.precisa_gravar).
import time
from datetime import datetime, timezone

import requests


def extrair_mes(ano, mes):
    inicio, fim = extracao.janela_do_mes(ano, mes)
    resposta = extracao.chamar(requests.get, extracao.montar_url(MOEDA, inicio, fim))
    valores = resposta.json()["value"]
    extracao.validar_resposta(valores, ano, mes)
    agora = datetime.now(timezone.utc)
    if not valores:
        return (JOB_RUN_ID, MOEDA, ano, mes, 0, None, None, False, agora.replace(tzinfo=None))

    pasta = f"{LANDING}/ano={ano}/mes={mes:02d}"
    os.makedirs(pasta, exist_ok=True)
    h = extracao.hash_conteudo(valores)
    ultimo = extracao.ultimo_snapshot(os.listdir(pasta))
    gravou = extracao.precisa_gravar(h, ultimo)
    arquivo = extracao.nome_snapshot(agora, h) if gravou else ultimo
    if gravou:
        with open(f"{pasta}/{arquivo}", "wb") as f:
            f.write(resposta.content)  # bytes como vieram da API
    return (JOB_RUN_ID, MOEDA, ano, mes, len(valores), h, arquivo, gravou, agora.replace(tzinfo=None))


if EXTRAIR:
    manifesto, falhas = [], []
    for mes in extracao.meses_do_ano(ANO):
        try:
            linha = extrair_mes(ANO, mes)
            manifesto.append(linha)
            print(f"{MOEDA} {ANO}-{mes:02d}: {linha[4]:>4} boletins  "
                  f"{'snapshot NOVO ' + linha[6] if linha[7] else 'sem mudança (' + str(linha[6]) + ')'}")
        except Exception as e:  # segue para os outros meses e falha no fim
            print(f"{MOEDA} {ANO}-{mes:02d}: ERRO {e}")
            falhas.append(mes)
        time.sleep(1)
    auditoria.registrar_extracoes(spark, manifesto)
    if falhas:
        raise RuntimeError(f"Meses com falha na extração: {falhas}")
    print(f"\nRecebidos da API: {sum(m[4] for m in manifesto)} | snapshots novos: {sum(m[7] for m in manifesto)}")
else:
    print("extrair=nao: usando o que já está na landing")

# COMMAND ----------

# 4) Bronze com Auto Loader: só lê arquivo novo (checkpoint), guarda o JSON como veio + auditoria
from pyspark.sql import functions as F

antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0

(
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaLocation", f"{CKPT}/_schema")
    .option("cloudFiles.partitionColumns", "ano,mes")
    .load(LANDING + "/")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .writeStream.option("checkpointLocation", CKPT)
    .trigger(availableNow=True)
    .toTable(TABELA)
    .awaitTermination()
)

depois = spark.table(TABELA).count()
print(f"Snapshots lidos nesta execução: {depois - antes} | snapshots na tabela: {depois}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reconciliação landing × bronze (condição de sucesso)
# MAGIC Para cada mês, o snapshot vigente do manifesto (última extração registrada) tem que estar na Bronze
# MAGIC **uma única vez** e com **o mesmo número de boletins**. Se não fechar, o Job falha aqui.

# COMMAND ----------

bronze = spark.table(TABELA).withColumn("arquivo", F.regexp_extract("_source_file", r"([^/]+)$", 1))
por_arquivo = bronze.groupBy("arquivo").agg(F.count("*").alias("linhas"), F.sum(F.size("value")).alias("na_bronze"))

manifesto_vigente = spark.sql(f"""
  SELECT ano, mes, arquivo, boletins
  FROM cambio.auditoria.extracoes
  WHERE moeda = '{MOEDA}' AND ano = {ANO} AND boletins > 0
  QUALIFY row_number() OVER (PARTITION BY ano, mes ORDER BY extraido_em DESC) = 1
""")

reconc = (
    manifesto_vigente.join(por_arquivo, "arquivo", "left")
    .withColumn("bate", (F.col("linhas") == 1) & (F.col("na_bronze") == F.col("boletins")))
    .orderBy("mes")
)
display(reconc)

meses_esperados = len(extracao.meses_do_ano(ANO))
resultado = reconc.agg(
    F.count("*").alias("meses"), F.sum(F.col("bate").cast("int")).alias("meses_ok"), F.sum("boletins").alias("boletins")
).first()
duplicados = por_arquivo.where("linhas > 1").count()

print(f"meses no manifesto: {resultado['meses']}/{meses_esperados} | meses que batem: {resultado['meses_ok']} "
      f"| arquivos lidos 2x: {duplicados}")
assert resultado["meses"] == meses_esperados, f"{MOEDA}: faltam meses na landing"
assert resultado["meses_ok"] == resultado["meses"], f"{MOEDA}: landing e bronze não fecham"
assert duplicados == 0, f"{MOEDA}: algum snapshot foi lido mais de uma vez pela Bronze"
print(f"OK: {resultado['boletins']} boletins da landing estão na bronze")

auditoria.registrar_metricas(spark, JOB_RUN_ID, TASK, MOEDA, {
    "snapshots_lidos": depois - antes,
    "snapshots_na_tabela": depois,
    "boletins_vigentes": resultado["boletins"],
})

# COMMAND ----------

# MAGIC %md
# MAGIC Para recomeçar uma moeda do zero, apague **juntos** a tabela e o checkpoint (e, se quiser, a landing):
# MAGIC ```python
# MAGIC spark.sql(f"DROP TABLE IF EXISTS {TABELA}")
# MAGIC dbutils.fs.rm(CKPT, recurse=True)
# MAGIC ```
