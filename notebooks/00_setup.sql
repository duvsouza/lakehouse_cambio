-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 · Setup do Unity Catalog
-- MAGIC Catálogo próprio `cambio`, schemas da arquitetura medalhão e volumes `landing` e `checkpoints`.
-- MAGIC (Os notebooks seguintes também garantem a estrutura, então este é só o ponto de partida manual.)

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS cambio COMMENT 'Projeto final: cotações PTAX do Banco Central';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS cambio.bronze COMMENT 'Dado como veio da API + colunas de auditoria';
CREATE SCHEMA IF NOT EXISTS cambio.silver COMMENT 'Dado tipado, deduplicado, com contrato e data quality';
CREATE SCHEMA IF NOT EXISTS cambio.gold   COMMENT 'Tabelas que respondem às perguntas de negócio';

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS cambio.bronze.landing     COMMENT 'Respostas cruas da API, uma pasta por moeda';
CREATE VOLUME IF NOT EXISTS cambio.bronze.checkpoints COMMENT 'Estado do Auto Loader, um checkpoint por moeda';

-- COMMAND ----------

SHOW VOLUMES IN cambio.bronze;
