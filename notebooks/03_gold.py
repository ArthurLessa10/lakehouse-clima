# Databricks notebook source
# MAGIC %md
# MAGIC # 03_gold · da Silver para as três respostas climáticas de negócio
# MAGIC
# MAGIC **Projeto Final · Lakehouse Climático (`clima`)**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Entra** | `clima.silver.medicoes_horarias` (43.800 horas das 5 capitais em 2025) |
# MAGIC | **Sai** | `clima.gold.clima_mensal_por_cidade`, `clima.gold.ranking_extremos_por_cidade`, `clima.gold.distribuicao_condicoes_por_cidade` |
# MAGIC | **Regra** | `CREATE OR REPLACE TABLE` com `COMMENT` explícito e conferência da soma de horas contra a Silver |

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS clima;
# MAGIC CREATE SCHEMA  IF NOT EXISTS clima.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Sazonalidade mensal: temperatura, amplitude térmica, umidade e chuva por cidade e mês

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE clima.gold.clima_mensal_por_cidade
# MAGIC COMMENT 'Resumo climático mensal por capital brasileira (2025, UTC). Grão: (mes, cidade). Origem: clima.silver.medicoes_horarias.'
# MAGIC AS
# MAGIC SELECT CAST(date_trunc('MONTH', medicao_em_utc) AS DATE)     AS mes,
# MAGIC        cidade,
# MAGIC        cidade_nome,
# MAGIC        uf,
# MAGIC        regiao,
# MAGIC        count(*)                                              AS horas_medidas,
# MAGIC        round(avg(temperatura_c), 2)                          AS temp_media_c,
# MAGIC        round(min(temperatura_c), 1)                          AS temp_min_c,
# MAGIC        round(max(temperatura_c), 1)                          AS temp_max_c,
# MAGIC        round(max(temperatura_c) - min(temperatura_c), 1)     AS amplitude_termica_c,
# MAGIC        round(avg(umidade_pct), 1)                            AS umidade_media_pct,
# MAGIC        round(sum(precipitacao_mm), 1)                        AS precipitacao_total_mm,
# MAGIC        count_if(precipitacao_mm > 0)                         AS horas_com_chuva,
# MAGIC        count_if(alerta_extremo != 'normal')                  AS horas_alerta_extremo
# MAGIC FROM clima.silver.medicoes_horarias
# MAGIC GROUP BY ALL
# MAGIC ORDER BY mes, cidade;
# MAGIC
# MAGIC SELECT * FROM clima.gold.clima_mensal_por_cidade ORDER BY mes, cidade;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Ranking de extremos climáticos em 2025 por capital e região

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE clima.gold.ranking_extremos_por_cidade
# MAGIC COMMENT 'Ranking anual (2025) de eventos climáticos extremos e recordes por capital/região. Grão: cidade. Origem: clima.silver.medicoes_horarias.'
# MAGIC AS
# MAGIC SELECT cidade,
# MAGIC        cidade_nome,
# MAGIC        uf,
# MAGIC        regiao,
# MAGIC        count(*)                                           AS horas_medidas,
# MAGIC        round(avg(temperatura_c), 2)                       AS temp_media_anual_c,
# MAGIC        round(min(temperatura_c), 1)                       AS temp_min_anual_c,
# MAGIC        round(max(temperatura_c), 1)                       AS temp_max_anual_c,
# MAGIC        round(avg(umidade_pct), 1)                         AS umidade_media_anual_pct,
# MAGIC        round(sum(precipitacao_mm), 1)                     AS precipitacao_anual_mm,
# MAGIC        round(max(vento_kmh), 1)                           AS vento_max_kmh,
# MAGIC        count_if(alerta_extremo = 'calor_extremo')         AS horas_calor_extremo,
# MAGIC        count_if(alerta_extremo = 'chuva_forte')           AS horas_chuva_forte,
# MAGIC        count_if(alerta_extremo = 'ar_seco_critico')       AS horas_ar_seco_critico,
# MAGIC        count_if(alerta_extremo != 'normal')               AS total_horas_extremo
# MAGIC FROM clima.silver.medicoes_horarias
# MAGIC GROUP BY ALL
# MAGIC ORDER BY total_horas_extremo DESC, precipitacao_anual_mm DESC;
# MAGIC
# MAGIC SELECT * FROM clima.gold.ranking_extremos_por_cidade ORDER BY total_horas_extremo DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Distribuição das condições meteorológicas (WMO) por cidade

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE clima.gold.distribuicao_condicoes_por_cidade
# MAGIC COMMENT 'Percentual de horas por condição meteorológica (WMO) em cada capital em 2025. Grão: (cidade, condicao_tempo). pct_da_cidade soma 100 em cada cidade.'
# MAGIC AS
# MAGIC SELECT cidade,
# MAGIC        cidade_nome,
# MAGIC        regiao,
# MAGIC        condicao_tempo,
# MAGIC        count(*)                                                               AS horas_medidas,
# MAGIC        round(100.0 * count(*) / sum(count(*)) OVER (PARTITION BY cidade), 1)  AS pct_da_cidade
# MAGIC FROM clima.silver.medicoes_horarias
# MAGIC GROUP BY ALL
# MAGIC ORDER BY cidade, horas_medidas DESC;
# MAGIC
# MAGIC SELECT * FROM clima.gold.distribuicao_condicoes_por_cidade ORDER BY cidade, horas_medidas DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferência obrigatória: soma das três tabelas Gold contra a Silver

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT s.cidade,
# MAGIC        s.na_silver,
# MAGIC        (SELECT sum(horas_medidas) FROM clima.gold.clima_mensal_por_cidade           WHERE cidade = s.cidade) AS gold_mensal,
# MAGIC        (SELECT sum(horas_medidas) FROM clima.gold.ranking_extremos_por_cidade       WHERE cidade = s.cidade) AS gold_extremos,
# MAGIC        (SELECT sum(horas_medidas) FROM clima.gold.distribuicao_condicoes_por_cidade WHERE cidade = s.cidade) AS gold_condicoes,
# MAGIC        s.na_silver = (SELECT sum(horas_medidas) FROM clima.gold.clima_mensal_por_cidade           WHERE cidade = s.cidade)
# MAGIC        AND s.na_silver = (SELECT sum(horas_medidas) FROM clima.gold.ranking_extremos_por_cidade   WHERE cidade = s.cidade)
# MAGIC        AND s.na_silver = (SELECT sum(horas_medidas) FROM clima.gold.distribuicao_condicoes_por_cidade WHERE cidade = s.cidade) AS bate_tudo
# MAGIC FROM (
# MAGIC   SELECT cidade, count(*) AS na_silver
# MAGIC   FROM clima.silver.medicoes_horarias
# MAGIC   GROUP BY cidade
# MAGIC ) AS s
# MAGIC ORDER BY s.cidade;
