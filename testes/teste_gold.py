# Databricks notebook source
# MAGIC %md
# MAGIC # Teste de aceitação 2/2: Gold
# MAGIC Roda **depois** do notebook `04_gold` de produção executado com `silver = gold = cambio.teste`.
# MAGIC
# MAGIC | Teste | Esperado |
# MAGIC |---|---|
# MAGIC | T6 | Dois anos: `variacao_anual` tem 1 ranking por ano. 2024: EUR em 1º (caiu 1%). 2025: USD em 1º |
# MAGIC | T5 | `oscilacao_intradia` EUR abr/2025: 1 dia sem abertura (amplitude indefinida) e 2 dias incompletos |
# MAGIC | — | `conferencia_gold_silver.bate` verdadeiro em todas as moedas |

# COMMAND ----------

T = "cambio.teste"
resultados = []


def confere(nome, obtido, esperado):
    ok = obtido == esperado
    resultados.append((nome, str(esperado), str(obtido), ok))
    print(f"{'OK ' if ok else 'FALHOU'}  {nome}: esperado {esperado}, obtido {obtido}")


anual = {(r.ano, r.moeda): r for r in spark.table(f"{T}.variacao_anual").collect()}
confere("T6 uma linha por moeda e ano", sorted(anual), [(2024, "EUR"), (2024, "USD"), (2025, "EUR"), (2025, "USD")])
confere("T6 2024: EUR em 1º", anual[(2024, "EUR")].posicao_valorizacao_real, 1)
confere("T6 2025: USD em 1º", anual[(2025, "USD")].posicao_valorizacao_real, 1)
confere("T6 2025 USD começa em 2025 (não mistura 2024)", str(anual[(2025, "USD")].de), "2025-04-23")
confere("T6 2025 USD usa o valor revisado", float(anual[(2025, "USD")].fechamento_final), 5.58)

osc = spark.table(f"{T}.oscilacao_intradia").where("moeda = 'EUR' AND mes = '2025-04-01'").first()
confere("T5 dias sem abertura", osc.dias_sem_abertura, 1)
confere("T5 dias incompletos", osc.dias_incompletos, 2)
confere("T5 dias no mês", osc.dias, 3)

conf = spark.table(f"{T}.conferencia_gold_silver").collect()
confere("Gold bate com a Silver em todas as moedas", all(r.bate for r in conf) and len(conf) == 2, True)

# COMMAND ----------

display(spark.createDataFrame(resultados, "teste string, esperado string, obtido string, ok boolean"))
falhas = [r[0] for r in resultados if not r[3]]
assert not falhas, f"Testes falharam: {falhas}"
print(f"Todos os {len(resultados)} testes da Gold passaram")
