-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold: respostas para o negócio
-- MAGIC **Pergunta:** em cada ano, frente a qual moeda forte (dólar, euro, libra) o real mais se valorizou, e em qual o
-- MAGIC câmbio oscilou mais dentro do mesmo dia?
-- MAGIC
-- MAGIC | Tabela | Grão | Exemplo de linha | Responde |
-- MAGIC |---|---|---|---|
-- MAGIC | `fechamento_mensal` | moeda × mês | (USD, 2025-04-01) → 20 dias, venda média 5,78 | Evolução do fechamento mês a mês |
-- MAGIC | `oscilacao_intradia` | moeda × mês | (GBP, 2025-10-01) → amplitude média 0,4%, pico 2,06% em 10/10 | Quanto a cotação se move entre os boletins do dia |
-- MAGIC | `variacao_anual` | moeda × ano | (USD, 2025) → -11,37%, posição 1 | Ranking **por ano**: frente a qual moeda o real ganhou mais |
-- MAGIC
-- MAGIC Parâmetros: `silver` (schema de origem) e `gold` (schema de destino). O Job usa `cambio.silver` → `cambio.gold`.
-- MAGIC O teste de aceitação roda este mesmo notebook apontando para um schema de teste.

-- COMMAND ----------

CREATE WIDGET TEXT silver DEFAULT "cambio.silver";
CREATE WIDGET TEXT gold DEFAULT "cambio.gold";
CREATE WIDGET TEXT moedas_esperadas DEFAULT "USD,EUR,GBP";

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:gold);

-- COMMAND ----------

CREATE OR REPLACE TABLE IDENTIFIER(:gold || '.fechamento_mensal')
COMMENT 'PTAX de fechamento (venda) por moeda e mês. Origem: silver.cotacoes, boletim = fechamento'
AS
SELECT
  moeda,
  CAST(date_trunc('MONTH', data) AS DATE)                                         AS mes,
  count(*)                                                                         AS dias_uteis,
  round(avg(cotacao_venda), 4)                                                     AS venda_media,
  min(cotacao_venda)                                                               AS venda_minima,
  max(cotacao_venda)                                                               AS venda_maxima,
  min_by(cotacao_venda, data)                                                      AS primeiro_fechamento,
  max_by(cotacao_venda, data)                                                      AS ultimo_fechamento,
  round((max_by(cotacao_venda, data) / min_by(cotacao_venda, data) - 1) * 100, 2) AS variacao_no_mes_pct
FROM IDENTIFIER(:silver || '.cotacoes')
WHERE boletim = 'fechamento'
GROUP BY ALL;

-- COMMAND ----------

-- Amplitude do dia = (maior venda - menor venda) / venda da ABERTURA. Sem abertura, o dia fica com amplitude NULL
-- (indefinida) em vez de usar outro boletim como base. Os dias com menos de 5 boletins têm menos pontos observados,
-- por isso a tabela mostra quantos dias incompletos entraram em cada mês.
CREATE OR REPLACE TABLE IDENTIFIER(:gold || '.oscilacao_intradia')
COMMENT 'Amplitude da venda entre os boletins do dia ((máx - mín) / abertura), por moeda e mês, com a cobertura de boletins'
AS
WITH por_dia AS (
  SELECT
    moeda,
    data,
    count(*)                                                AS boletins,
    max(CASE WHEN boletim = 'abertura' THEN cotacao_venda END) AS abertura,
    (max(cotacao_venda) - min(cotacao_venda))
      / max(CASE WHEN boletim = 'abertura' THEN cotacao_venda END) * 100 AS amplitude_pct
  FROM IDENTIFIER(:silver || '.cotacoes')
  GROUP BY moeda, data
)
SELECT
  moeda,
  CAST(date_trunc('MONTH', data) AS DATE) AS mes,
  count(*)                                AS dias,
  count_if(boletins < 5)                  AS dias_incompletos,
  count_if(abertura IS NULL)              AS dias_sem_abertura,
  sum(boletins)                           AS boletins,
  round(avg(amplitude_pct), 3)            AS amplitude_media_pct,
  round(max(amplitude_pct), 3)            AS amplitude_maxima_pct,
  max_by(data, amplitude_pct)             AS dia_mais_agitado
FROM por_dia
GROUP BY ALL;

-- COMMAND ----------

CREATE OR REPLACE TABLE IDENTIFIER(:gold || '.variacao_anual')
COMMENT 'Variação do fechamento entre o primeiro e o último dia útil de cada ano, por moeda. Negativo = real se valorizou. Ranking dentro do ano'
AS
WITH f AS (
  SELECT moeda, year(data) AS ano, data, cotacao_venda
  FROM IDENTIFIER(:silver || '.cotacoes')
  WHERE boletim = 'fechamento'
)
SELECT
  moeda,
  ano,
  min(data)                                                                        AS de,
  max(data)                                                                        AS ate,
  count(*)                                                                         AS dias_uteis,
  min_by(cotacao_venda, data)                                                      AS fechamento_inicial,
  max_by(cotacao_venda, data)                                                      AS fechamento_final,
  round((max_by(cotacao_venda, data) / min_by(cotacao_venda, data) - 1) * 100, 2) AS variacao_pct,
  rank() OVER (PARTITION BY ano ORDER BY max_by(cotacao_venda, data) / min_by(cotacao_venda, data)) AS posicao_valorizacao_real
FROM f
GROUP BY moeda, ano;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Conferência Gold × Silver (condição de sucesso)
-- MAGIC Cada Gold tem que somar exatamente o que a Silver tem no recorte dela, e todas as moedas esperadas têm que estar
-- MAGIC presentes. `assert_true` faz a task falhar se não bater.

-- COMMAND ----------

-- Tabela (e não view): views não aceitam parâmetros, e a conferência fica guardada como evidência da última execução
CREATE OR REPLACE TABLE IDENTIFIER(:gold || '.conferencia_gold_silver')
COMMENT 'Evidência da última execução: somas de cada Gold contra a Silver, por moeda'
AS
WITH s  AS (SELECT moeda, count_if(boletim = 'fechamento') AS fechamentos_na_silver, count(*) AS linhas_na_silver
            FROM IDENTIFIER(:silver || '.cotacoes') GROUP BY moeda),
     g1 AS (SELECT moeda, sum(dias_uteis) AS gold_fechamento_mensal  FROM IDENTIFIER(:gold || '.fechamento_mensal')  GROUP BY moeda),
     g2 AS (SELECT moeda, sum(dias_uteis) AS gold_variacao_anual     FROM IDENTIFIER(:gold || '.variacao_anual')     GROUP BY moeda),
     g3 AS (SELECT moeda, sum(boletins)   AS gold_oscilacao_boletins FROM IDENTIFIER(:gold || '.oscilacao_intradia') GROUP BY moeda)
SELECT
  s.moeda,
  s.fechamentos_na_silver, g1.gold_fechamento_mensal, g2.gold_variacao_anual,
  s.linhas_na_silver,      g3.gold_oscilacao_boletins,
  coalesce(s.fechamentos_na_silver = g1.gold_fechamento_mensal
       AND s.fechamentos_na_silver = g2.gold_variacao_anual
       AND s.linhas_na_silver = g3.gold_oscilacao_boletins, false) AS bate
FROM s
LEFT JOIN g1 USING (moeda)
LEFT JOIN g2 USING (moeda)
LEFT JOIN g3 USING (moeda);

SELECT * FROM IDENTIFIER(:gold || '.conferencia_gold_silver') ORDER BY moeda;

-- COMMAND ----------

SELECT
  assert_true(bool_and(bate), 'Gold não fecha com a Silver')                           AS gold_bate_com_silver,
  assert_true(size(array_except(split(:moedas_esperadas, ','), collect_set(moeda))) = 0,
              'Falta moeda esperada na Silver')                                         AS todas_as_moedas
FROM IDENTIFIER(:gold || '.conferencia_gold_silver');

-- COMMAND ----------

SELECT * FROM IDENTIFIER(:gold || '.variacao_anual') ORDER BY ano, posicao_valorizacao_real;
