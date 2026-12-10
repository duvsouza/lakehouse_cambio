-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold: respostas para o negócio
-- MAGIC **Pergunta:** em 2025, frente a qual moeda forte (dólar, euro, libra) o real mais se valorizou, e em qual o câmbio
-- MAGIC oscilou mais dentro do mesmo dia?
-- MAGIC
-- MAGIC | Tabela | Grão | Responde |
-- MAGIC |---|---|---|
-- MAGIC | `cambio.gold.fechamento_mensal` | moeda × mês | Como o fechamento evoluiu mês a mês e quanto variou em cada mês |
-- MAGIC | `cambio.gold.oscilacao_intradia` | moeda × mês | Quanto a cotação se move entre os boletins de um mesmo dia |
-- MAGIC | `cambio.gold.variacao_anual` | moeda | Ranking: frente a qual moeda o real ganhou ou perdeu mais no período |

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS cambio.gold;

-- COMMAND ----------

CREATE OR REPLACE TABLE cambio.gold.fechamento_mensal
COMMENT 'PTAX de fechamento (venda) por moeda e mês. Fonte: cambio.silver.cotacoes, boletim = fechamento'
AS
SELECT
  moeda,
  CAST(date_trunc('MONTH', data) AS DATE)                                     AS mes,
  count(*)                                                                     AS dias_uteis,
  round(avg(cotacao_venda), 4)                                                 AS venda_media,
  min(cotacao_venda)                                                           AS venda_minima,
  max(cotacao_venda)                                                           AS venda_maxima,
  min_by(cotacao_venda, data)                                                  AS primeiro_fechamento,
  max_by(cotacao_venda, data)                                                  AS ultimo_fechamento,
  round((max_by(cotacao_venda, data) / min_by(cotacao_venda, data) - 1) * 100, 2) AS variacao_no_mes_pct
FROM cambio.silver.cotacoes
WHERE boletim = 'fechamento'
GROUP BY ALL;

-- COMMAND ----------

CREATE OR REPLACE TABLE cambio.gold.oscilacao_intradia
COMMENT 'Amplitude da venda entre os boletins do mesmo dia ((máx - mín) / abertura), por moeda e mês'
AS
WITH por_dia AS (
  SELECT
    moeda,
    data,
    count(*)                                                        AS boletins,
    (max(cotacao_venda) - min(cotacao_venda)) / min_by(cotacao_venda, cotado_em) * 100 AS amplitude_pct
  FROM cambio.silver.cotacoes
  GROUP BY moeda, data
)
SELECT
  moeda,
  CAST(date_trunc('MONTH', data) AS DATE) AS mes,
  count(*)                                AS dias,
  sum(boletins)                           AS boletins,
  round(avg(amplitude_pct), 3)            AS amplitude_media_pct,
  round(max(amplitude_pct), 3)            AS amplitude_maxima_pct,
  max_by(data, amplitude_pct)             AS dia_mais_agitado
FROM por_dia
GROUP BY ALL;

-- COMMAND ----------

CREATE OR REPLACE TABLE cambio.gold.variacao_anual
COMMENT 'Variação do fechamento entre o primeiro e o último dia útil do período, por moeda. Negativo = real se valorizou'
AS
WITH f AS (
  SELECT moeda, data, cotacao_venda
  FROM cambio.silver.cotacoes
  WHERE boletim = 'fechamento'
)
SELECT
  moeda,
  min(data)                                                                    AS de,
  max(data)                                                                    AS ate,
  count(*)                                                                     AS dias_uteis,
  min_by(cotacao_venda, data)                                                  AS fechamento_inicial,
  max_by(cotacao_venda, data)                                                  AS fechamento_final,
  round((max_by(cotacao_venda, data) / min_by(cotacao_venda, data) - 1) * 100, 2) AS variacao_pct,
  rank() OVER (ORDER BY max_by(cotacao_venda, data) / min_by(cotacao_venda, data)) AS posicao_valorizacao_real
FROM f
GROUP BY moeda;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Conferência Gold × Silver
-- MAGIC Cada Gold tem que somar exatamente o que a Silver tem no recorte dela. `bate` precisa ser `true` em todas as linhas.

-- COMMAND ----------

WITH s  AS (SELECT moeda, count_if(boletim = 'fechamento') AS fechamentos_na_silver, count(*) AS linhas_na_silver
            FROM cambio.silver.cotacoes GROUP BY moeda),
     g1 AS (SELECT moeda, sum(dias_uteis) AS gold_fechamento_mensal FROM cambio.gold.fechamento_mensal GROUP BY moeda),
     g2 AS (SELECT moeda, sum(dias_uteis) AS gold_variacao_anual    FROM cambio.gold.variacao_anual    GROUP BY moeda),
     g3 AS (SELECT moeda, sum(boletins)   AS gold_oscilacao_boletins FROM cambio.gold.oscilacao_intradia GROUP BY moeda)
SELECT
  s.moeda,
  s.fechamentos_na_silver, g1.gold_fechamento_mensal, g2.gold_variacao_anual,
  s.linhas_na_silver,      g3.gold_oscilacao_boletins,
  s.fechamentos_na_silver = g1.gold_fechamento_mensal
    AND s.fechamentos_na_silver = g2.gold_variacao_anual
    AND s.linhas_na_silver = g3.gold_oscilacao_boletins AS bate
FROM s
LEFT JOIN g1 USING (moeda)
LEFT JOIN g2 USING (moeda)
LEFT JOIN g3 USING (moeda)
ORDER BY s.moeda;

-- COMMAND ----------

SELECT * FROM cambio.gold.variacao_anual ORDER BY posicao_valorizacao_real;
