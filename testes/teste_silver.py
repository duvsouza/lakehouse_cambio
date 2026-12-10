# Databricks notebook source
# MAGIC %md
# MAGIC # Teste de aceitação 1/2: Bronze → Silver
# MAGIC Dados **sintéticos** no schema `cambio.teste` (a produção não é tocada), passando pelo mesmo código da Silver
# MAGIC (`src/cambio/silver.py`).
# MAGIC
# MAGIC | Teste | Cenário | Esperado |
# MAGIC |---|---|---|
# MAGIC | T1 | Fechamento republicado (23/04) | 1 conflito na entrada, 1 linha na Silver (a mais recente) |
# MAGIC | T2 | Primeira carga + reexecução | 1º MERGE insere tudo; 2º MERGE: 0 linhas |
# MAGIC | T3 | Revisão: snapshot novo corrige 1 boletim **com o mesmo horário** | 1 UPDATE; MERGE seguinte: 0 |
# MAGIC | T4 | Venda < compra | Linha vai para rejeitadas e não entra na Silver |
# MAGIC | T5 | Dia sem abertura e dia incompleto | Entram na Silver (verificados na Gold, teste 2/2) |
# MAGIC | T6 | Dois anos (2024 e 2025) | Ranking independente por ano (verificado na Gold, teste 2/2) |

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
from pyspark.sql import functions as F  # noqa: E402

from cambio import silver as sv  # noqa: E402

T = "cambio.teste"
spark.sql(f"DROP SCHEMA IF EXISTS {T} CASCADE")
spark.sql(f"CREATE SCHEMA {T} COMMENT 'Testes de aceitação (dados sintéticos)'")
spark.sql(sv.ddl_silver(f"{T}.cotacoes"))
spark.sql(sv.ddl_rejeitadas(f"{T}.cotacoes_rejeitadas"))

# COMMAND ----------

# Construtores de dados sintéticos no formato da Bronze (o que o Auto Loader gera a partir da API)
SCHEMA_BRONZE = (
    "value array<struct<cotacaoCompra:double,cotacaoVenda:double,dataHoraCotacao:string,"
    "paridadeCompra:double,paridadeVenda:double,tipoBoletim:string>>, ano int, mes int, _source_file string"
)


def b(data, hora, tipo, venda, compra=None):
    compra = round(venda - 0.0006, 4) if compra is None else compra
    return (compra, venda, f"{data} {hora}", 1.0, 1.0, tipo)


def dia(data, fechamento, base=None):
    """Dia normal: abertura, 3 intermediários e fechamento."""
    base = base or fechamento
    return [
        b(data, "10:05:00.000", "Abertura", round(base * 1.002, 4)),
        b(data, "11:05:00.000", "Intermediário", round(base * 0.998, 4)),
        b(data, "12:05:00.000", "Intermediário", round(base * 1.004, 4)),
        b(data, "13:05:00.000", "Intermediário", round(base * 1.001, 4)),
        b(data, "13:05:00.100", "Fechamento", fechamento),
    ]


def snapshot(moeda, ano, mes, nome, boletins):
    return (boletins, ano, mes, f"/Volumes/teste/landing/ptax/{moeda}/ano={ano}/mes={mes:02d}/{nome}")


def bronze(*snapshots):
    return spark.createDataFrame(list(snapshots), SCHEMA_BRONZE)


A, B = "20261210T100000Z_aaaaaaaaaaaa.json", "20261210T110000Z_bbbbbbbbbbbb.json"

usd_2024 = snapshot("USD", 2024, 12, A, dia("2024-12-02", 5.00) + dia("2024-12-03", 5.10))
usd_2025_a = snapshot("USD", 2025, 4, A,
                      dia("2025-04-23", 5.70) + [b("2025-04-23", "13:05:00.200", "Fechamento", 5.70)]  # T1
                      + dia("2025-04-24", 5.60))
usd_2025_b = snapshot("USD", 2025, 4, B,  # T3: mesmo conteúdo, só o fechamento de 24/04 corrigido, mesmo horário
                      dia("2025-04-23", 5.70) + [b("2025-04-23", "13:05:00.200", "Fechamento", 5.70)]
                      + dia("2025-04-24", 5.58, base=5.60))

eur_2024 = snapshot("EUR", 2024, 12, A, dia("2024-12-02", 6.00) + dia("2024-12-03", 5.94))
eur_24 = dia("2025-04-24", 6.45)
eur_24[2] = b("2025-04-24", "12:05:00.000", "Intermediário", 6.40, compra=6.46)  # T4: venda < compra
eur_2025 = snapshot("EUR", 2025, 4, A,
                    dia("2025-04-23", 6.40) + eur_24
                    + [b("2025-04-25", "12:05:00.000", "Intermediário", 6.48),  # T5: sem abertura
                       b("2025-04-25", "13:05:00.100", "Fechamento", 6.50)])

# COMMAND ----------

def carregar(bronze_df, moeda):
    """Mesma composição do notebook 03_silver."""
    linhas = sv.explodir(sv.snapshot_vigente(bronze_df), moeda)
    conflitos = sv.contar_conflitos(linhas)
    assert sv.contar_chave_nula(linhas) == 0
    dedup = sv.deduplicar(linhas)
    validas, rejeitadas = sv.separar_rejeitadas(dedup)
    origem = sv.marcar_alertas(validas).drop("_r3", "_r4").withColumn("_atualizado_na_silver", F.current_timestamp())
    sv.gravar_rejeitadas(spark, rejeitadas, f"{T}.cotacoes_rejeitadas", "teste")
    return origem, conflitos


resultados = []


def confere(nome, obtido, esperado):
    ok = obtido == esperado
    resultados.append((nome, str(esperado), str(obtido), ok))
    print(f"{'OK ' if ok else 'FALHOU'}  {nome}: esperado {esperado}, obtido {obtido}")


# T1 + T2: USD, primeira carga (2024 + snapshot A de 2025)
origem, conflitos = carregar(bronze(usd_2024, usd_2025_a), "USD")
confere("T1 conflitos na entrada (fechamento republicado)", conflitos, 1)
m1 = sv.merge_silver(spark, origem, f"{T}.cotacoes", "USD")
confere("T2 1º MERGE insere 20 linhas", (m1["num_inserted_rows"], m1["num_updated_rows"]), (20, 0))
m2 = sv.merge_silver(spark, origem, f"{T}.cotacoes", "USD")
confere("T2 2º MERGE afeta 0 linhas", m2["num_affected_rows"], 0)
fech_23 = spark.sql(f"SELECT cotado_em FROM {T}.cotacoes WHERE moeda='USD' AND data='2025-04-23' AND boletim='fechamento'")
confere("T1 fica o fechamento mais recente", str(fech_23.first()[0]), "2025-04-23 13:05:00.200000")

# T3: revisão chega como snapshot B (os dois snapshots estão na Bronze; vale o mais recente)
origem_b, _ = carregar(bronze(usd_2024, usd_2025_a, usd_2025_b), "USD")
m3 = sv.merge_silver(spark, origem_b, f"{T}.cotacoes", "USD")
confere("T3 revisão: 1 UPDATE, 0 INSERT", (m3["num_updated_rows"], m3["num_inserted_rows"]), (1, 0))
m4 = sv.merge_silver(spark, origem_b, f"{T}.cotacoes", "USD")
confere("T3 MERGE seguinte afeta 0 linhas", m4["num_affected_rows"], 0)
venda_24 = spark.sql(f"SELECT cotacao_venda FROM {T}.cotacoes WHERE moeda='USD' AND data='2025-04-24' AND boletim='fechamento'")
confere("T3 valor corrigido na Silver", float(venda_24.first()[0]), 5.58)
confere("T3 nenhum intermediário extra com 2 snapshots",
        spark.table(f"{T}.cotacoes").where("moeda='USD'").count(), 20)

# T4 + T5: EUR
origem_eur, _ = carregar(bronze(eur_2024, eur_2025), "EUR")
sv.merge_silver(spark, origem_eur, f"{T}.cotacoes", "EUR")
confere("T4 linha rejeitada gravada", spark.table(f"{T}.cotacoes_rejeitadas").count(), 1)
confere("T4 rejeitada fora da Silver",
        spark.table(f"{T}.cotacoes").where("moeda='EUR' AND data='2025-04-24'").count(), 4)
confere("T5 dia sem abertura entra na Silver",
        spark.table(f"{T}.cotacoes").where("moeda='EUR' AND data='2025-04-25'").count(), 2)

# COMMAND ----------

display(spark.createDataFrame(resultados, "teste string, esperado string, obtido string, ok boolean"))
falhas = [r[0] for r in resultados if not r[3]]
assert not falhas, f"Testes falharam: {falhas}"
print(f"Todos os {len(resultados)} testes da Silver passaram")
