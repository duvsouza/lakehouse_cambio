# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze única: PTAX do Banco Central → landing → bronze
# MAGIC
# MAGIC **Um** notebook para todas as moedas. A fatia da API é a **moeda** (widget `moeda`); a pasta da landing,
# MAGIC o checkpoint e a tabela saem dela:
# MAGIC
# MAGIC | moeda | landing | tabela |
# MAGIC |---|---|---|
# MAGIC | USD | `/Volumes/cambio/bronze/landing/ptax/USD/ano=2025/mes=MM.json` | `cambio.bronze.ptax_usd_raw` |
# MAGIC | EUR | `/Volumes/cambio/bronze/landing/ptax/EUR/...` | `cambio.bronze.ptax_eur_raw` |
# MAGIC
# MAGIC API: `https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/CotacaoMoedaPeriodo(...)`. Pública, sem chave,
# MAGIC JSON. Cada dia útil tem 5 boletins (Abertura, 3 Intermediários, Fechamento).

# COMMAND ----------

# 1) Parâmetros
MOEDAS = ["USD", "EUR", "GBP"]

dbutils.widgets.dropdown("moeda", "USD", MOEDAS)
dbutils.widgets.text("ano", "2025")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

MOEDA = dbutils.widgets.get("moeda")
ANO = int(dbutils.widgets.get("ano"))
EXTRAIR = dbutils.widgets.get("extrair") == "sim"

TOPICO = "ptax"
LANDING = f"/Volumes/cambio/bronze/landing/{TOPICO}/{MOEDA}"
CKPT = f"/Volumes/cambio/bronze/checkpoints/{TOPICO}/{MOEDA}"
TABELA = f"cambio.bronze.{TOPICO}_{MOEDA.lower()}_raw"

URL = (
    "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/"
    "CotacaoMoedaPeriodo(moeda=@moeda,dataInicial=@dataInicial,dataFinalCotacao=@dataFinalCotacao)"
)
# A API não informa total nem limite na resposta. Um mês tem ~110 boletins; pedimos até LIMITE e,
# se vier LIMITE ou mais, falhamos (seria preciso paginar com $skip) em vez de gravar um mês incompleto.
LIMITE = 1000

print(f"moeda={MOEDA} ano={ANO} extrair={EXTRAIR}\nlanding={LANDING}\ncheckpoint={CKPT}\ntabela={TABELA}")

# COMMAND ----------

# 2) Garantir a estrutura
spark.sql("CREATE CATALOG IF NOT EXISTS cambio")
spark.sql("CREATE SCHEMA IF NOT EXISTS cambio.bronze")
spark.sql("CREATE VOLUME IF NOT EXISTS cambio.bronze.landing")
spark.sql("CREATE VOLUME IF NOT EXISTS cambio.bronze.checkpoints")

# COMMAND ----------

# 3) Extração: API → landing, um arquivo por mês, conferido antes de gravar
import calendar
import json
import os
import time
from datetime import date

import requests


def chamar(url, tentativas=5):
    """429 e 5xx: espera e tenta de novo. Outros 4xx: o pedido está errado, falha na hora."""
    for i in range(tentativas):
        r = requests.get(url, timeout=60)
        if r.status_code == 200:
            return r
        if r.status_code == 429 or r.status_code >= 500:
            print(f"  HTTP {r.status_code}, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        raise RuntimeError(f"HTTP {r.status_code}: {r.text[:300]}")
    raise RuntimeError(f"Sem resposta após {tentativas} tentativas")


def extrair_mes(ano, mes):
    inicio = date(ano, mes, 1)
    fim = min(date(ano, mes, calendar.monthrange(ano, mes)[1]), date.today())
    url = (
        f"{URL}?@moeda='{MOEDA}'&@dataInicial='{inicio:%m-%d-%Y}'"
        f"&@dataFinalCotacao='{fim:%m-%d-%Y}'&$top={LIMITE}&$format=json"
    )
    resposta = chamar(url)
    valores = resposta.json()["value"]
    recebidos = len(valores)

    # Conferências antes de gravar
    if recebidos >= LIMITE:
        raise ValueError(f"{ano}-{mes:02d}: vieram {recebidos} (= limite). Precisaria paginar.")
    fora_do_mes = [v for v in valores if not v["dataHoraCotacao"].startswith(f"{ano}-{mes:02d}")]
    if fora_do_mes:
        raise ValueError(f"{ano}-{mes:02d}: {len(fora_do_mes)} cotações fora da janela pedida")
    if recebidos == 0:
        return 0  # mês sem pregão (ex.: futuro) não gera arquivo

    pasta = f"{LANDING}/ano={ano}"
    os.makedirs(pasta, exist_ok=True)
    with open(f"{pasta}/mes={mes:02d}.json", "wb") as f:  # caminho determinístico: rodar de novo sobrescreve
        f.write(resposta.content)  # bytes como vieram da API
    return recebidos


def extrair_ano(ano):
    ultimo = 12 if ano < date.today().year else date.today().month
    total, falhas = 0, []
    for mes in range(1, ultimo + 1):
        try:
            n = extrair_mes(ano, mes)
            print(f"{MOEDA} {ano}-{mes:02d}: {n} boletins")
            total += n
        except Exception as e:  # segue para os outros meses e falha no fim
            print(f"{MOEDA} {ano}-{mes:02d}: ERRO {e}")
            falhas.append(mes)
        time.sleep(1)
    if falhas:
        raise RuntimeError(f"Meses com falha: {falhas}")
    return total


if EXTRAIR:
    TOTAL_API = extrair_ano(ANO)
    print(f"\nTotal recebido da API: {TOTAL_API}")
else:
    print("extrair=nao: usando o que já está na landing")

# COMMAND ----------

# Conferência da landing: arquivos no volume
arquivos = dbutils.fs.ls(f"{LANDING}/ano={ANO}")
for a in arquivos:
    print(f"{a.name:<14} {a.size:>8} bytes")
print(f"{len(arquivos)} arquivos, {sum(a.size for a in arquivos)} bytes")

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
    .option("cloudFiles.partitionColumns", "ano")
    .load(LANDING + "/")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .writeStream.option("checkpointLocation", CKPT)
    .trigger(availableNow=True)
    .toTable(TABELA)
    .awaitTermination()
)

depois = spark.table(TABELA).count()
boletins = spark.table(TABELA).select(F.sum(F.size("value"))).first()[0]
print(f"Arquivos lidos nesta execução: {depois - antes}")
print(f"Linhas (arquivos) na tabela:   {depois}")
print(f"Boletins dentro dos arquivos:  {boletins}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Conferência landing × bronze
# MAGIC Cada linha da bronze é um arquivo (um mês). O número de boletins por mês tem que bater com o que a
# MAGIC extração imprimiu, e não pode haver mês repetido.

# COMMAND ----------

display(
    spark.table(TABELA)
    .groupBy("ano", F.regexp_extract("_source_file", r"mes=([0-9]+)", 1).alias("mes"))
    .agg(F.count("*").alias("arquivos"), F.sum(F.size("value")).alias("boletins"))
    .orderBy("ano", "mes")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Para recomeçar uma moeda do zero, apague **juntos** a tabela e o checkpoint:
# MAGIC ```python
# MAGIC spark.sql(f"DROP TABLE IF EXISTS {TABELA}")
# MAGIC dbutils.fs.rm(CKPT, recurse=True)
# MAGIC ```
