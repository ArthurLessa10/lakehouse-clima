# Databricks notebook source
# MAGIC %md
# MAGIC # 02_silver · da Bronze para a Silver com contrato, Data Quality e MERGE idempotente
# MAGIC
# MAGIC **Projeto Final · Lakehouse Climático (`clima`)**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetro** | `cidade` (`manaus`, `salvador`, `brasilia`, `sao_paulo`, `curitiba`) |
# MAGIC | **Entra** | `clima.bronze.<cidade>_raw` · 1 linha = 1 mês (JSON com arrays horários) |
# MAGIC | **Sai** | `clima.silver.medicoes_horarias` · 1 linha = 1 hora (UTC) de 1 cidade |
# MAGIC | **Chave** | `(cidade, medicao_em_utc)` |
# MAGIC | **Versão** | `_hash_medicao` (SHA-256 das 5 variáveis climáticas): a Open-Meteo Archive não publica `updated_at` por hora, então o hash detecta qualquer revisão histórica e garante `0` linhas mexidas quando nada muda |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Contrato explícito da Silver (`CREATE TABLE` + `COMMENT`)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS clima;
# MAGIC CREATE SCHEMA  IF NOT EXISTS clima.silver;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS clima.silver.medicoes_horarias (
# MAGIC   cidade                 STRING    NOT NULL COMMENT 'Identificador da capital (fatia da Bronze): manaus, salvador, brasilia, sao_paulo, curitiba',
# MAGIC   medicao_em_utc         TIMESTAMP NOT NULL COMMENT 'Instante da medição horária em UTC (grão temporal)',
# MAGIC   cidade_nome            STRING    NOT NULL COMMENT 'Nome legível da capital brasileira',
# MAGIC   uf                     STRING    NOT NULL COMMENT 'Unidade Federativa (2 letras)',
# MAGIC   regiao                 STRING    NOT NULL COMMENT 'Grande região geográfica do Brasil (IBGE)',
# MAGIC   latitude               DOUBLE             COMMENT 'Latitude retornada pela grade da API Open-Meteo',
# MAGIC   longitude              DOUBLE             COMMENT 'Longitude retornada pela grade da API Open-Meteo',
# MAGIC   altitude_m             DOUBLE             COMMENT 'Altitude do ponto de grade em metros',
# MAGIC   temperatura_c          DOUBLE             COMMENT 'Temperatura do ar a 2 metros de altura, em °C',
# MAGIC   umidade_pct            INT                COMMENT 'Umidade relativa do ar a 2 metros, de 0 a 100%',
# MAGIC   precipitacao_mm        DOUBLE             COMMENT 'Precipitação acumulada na hora, em milímetros',
# MAGIC   vento_kmh              DOUBLE             COMMENT 'Velocidade do vento a 10 metros, em km/h',
# MAGIC   codigo_tempo_wmo       INT                COMMENT 'Código meteorológico padrão WMO (0 a 99)',
# MAGIC   condicao_tempo         STRING             COMMENT 'Tradução legível do código WMO (Céu limpo, Nublado, Garoa, Chuva, Tempestade...)',
# MAGIC   alerta_extremo         STRING    NOT NULL COMMENT 'Marcação de Data Quality (DQ4): normal, calor_extremo (>=35°C), chuva_forte (>=10mm/h) ou ar_seco_critico (<=15%)',
# MAGIC   _hash_medicao          STRING    NOT NULL COMMENT 'SHA-256 das 5 medições climáticas: critério de versão usado no MERGE',
# MAGIC   _arquivo_origem        STRING             COMMENT 'Arquivo JSON na landing de onde esta versão veio',
# MAGIC   _atualizado_na_silver  TIMESTAMP          COMMENT 'Timestamp UTC de quando o MERGE gravou esta linha',
# MAGIC   CONSTRAINT medicoes_horarias_pk PRIMARY KEY (cidade, medicao_em_utc)
# MAGIC )
# MAGIC COMMENT 'Medições climáticas horárias (UTC) de 5 capitais brasileiras (1 por região). Grão: (cidade, medicao_em_utc). Todas as horas permanecem na Silver, inclusive horas sem chuva (precipitacao_mm = 0).'
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true);

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CIDADES_META = {
    "manaus":    {"nome": "Manaus",    "uf": "AM", "regiao": "Norte"},
    "salvador":  {"nome": "Salvador",  "uf": "BA", "regiao": "Nordeste"},
    "brasilia":  {"nome": "Brasília",  "uf": "DF", "regiao": "Centro-Oeste"},
    "sao_paulo": {"nome": "São Paulo", "uf": "SP", "regiao": "Sudeste"},
    "curitiba":  {"nome": "Curitiba",  "uf": "PR", "regiao": "Sul"},
}

dbutils.widgets.dropdown("cidade", "sao_paulo", list(CIDADES_META))

CIDADE  = dbutils.widgets.get("cidade")
if CIDADE not in CIDADES_META:
    raise ValueError(f"Cidade inválida: '{CIDADE}'")

META    = CIDADES_META[CIDADE]
BRONZE  = f"clima.bronze.{CIDADE}_raw"
SILVER  = "clima.silver.medicoes_horarias"
COLUNAS = spark.table(SILVER).columns

print(f"cidade={CIDADE} ({META['nome']}/{META['uf']} - {META['regiao']})  {BRONZE} -> {SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Grão e Tipagem: explodir arrays horários da Bronze para 1 linha por hora

# COMMAND ----------

bronze = spark.table(BRONZE)

explodido = bronze.select(
    F.col("latitude").cast("double").alias("latitude"),
    F.col("longitude").cast("double").alias("longitude"),
    F.col("elevation").cast("double").alias("altitude_m"),
    F.col("_source_file").alias("_arquivo_origem"),
    F.col("_ingested_at"),
    F.explode(
        F.arrays_zip(
            F.col("hourly.time"),
            F.col("hourly.temperature_2m"),
            F.col("hourly.relative_humidity_2m"),
            F.col("hourly.precipitation"),
            F.col("hourly.wind_speed_10m"),
            F.col("hourly.weather_code"),
        )
    ).alias("r"),
)

wmo = F.col("r.weather_code").cast("int")
condicao_expr = (
    F.when(wmo == 0, "Céu limpo")
     .when(wmo.isin(1, 2, 3), "Nublado")
     .when(wmo.isin(45, 48), "Nevoeiro")
     .when(wmo.isin(51, 53, 55, 56, 57), "Garoa")
     .when(wmo.isin(61, 63, 65, 66, 67, 80, 81, 82), "Chuva")
     .when(wmo.isin(71, 73, 75, 77, 85, 86), "Neve")
     .when(wmo.isin(95, 96, 99), "Tempestade")
     .otherwise(F.concat(F.lit("wmo:"), wmo.cast("string")))
)

temp_c = F.col("r.temperature_2m").cast("double")
umid   = F.col("r.relative_humidity_2m").cast("int")
chuva  = F.col("r.precipitation").cast("double")
vento  = F.col("r.wind_speed_10m").cast("double")

alerta_expr = (
    F.when(temp_c >= 35.0, "calor_extremo")
     .when(chuva >= 10.0, "chuva_forte")
     .when(umid <= 15, "ar_seco_critico")
     .otherwise("normal")
)

normalizado = (
    explodido.select(
        F.lit(CIDADE).alias("cidade"),
        F.to_timestamp(F.col("r.time"), "yyyy-MM-dd'T'HH:mm").alias("medicao_em_utc"),
        F.lit(META["nome"]).alias("cidade_nome"),
        F.lit(META["uf"]).alias("uf"),
        F.lit(META["regiao"]).alias("regiao"),
        F.col("latitude"),
        F.col("longitude"),
        F.col("altitude_m"),
        temp_c.alias("temperatura_c"),
        umid.alias("umidade_pct"),
        chuva.alias("precipitacao_mm"),
        vento.alias("vento_kmh"),
        wmo.alias("codigo_tempo_wmo"),
        condicao_expr.alias("condicao_tempo"),
        alerta_expr.alias("alerta_extremo"),
        F.sha2(
            F.concat_ws(
                "|",
                F.coalesce(temp_c.cast("string"), F.lit("NULL")),
                F.coalesce(umid.cast("string"), F.lit("NULL")),
                F.coalesce(chuva.cast("string"), F.lit("NULL")),
                F.coalesce(vento.cast("string"), F.lit("NULL")),
                F.coalesce(wmo.cast("string"), F.lit("NULL")),
            ),
            256,
        ).alias("_hash_medicao"),
        F.col("_arquivo_origem"),
        F.col("_ingested_at"),
    )
)

print(f"Bronze ({BRONZE}): {bronze.count()} arquivos -> {normalizado.count():,} horas explodidas".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Deduplicação pré-MERGE (1 linha por `(cidade, medicao_em_utc)`)
# MAGIC Se um mesmo mês for reenviado na Bronze, fica a ingestão mais recente antes do `MERGE`.

# COMMAND ----------

janela_recente = (
    Window.partitionBy("cidade", "medicao_em_utc")
          .orderBy(F.col("_ingested_at").desc(), F.col("_arquivo_origem").desc())
)

origem = (
    normalizado
    .withColumn("_ord", F.row_number().over(janela_recente))
    .where("_ord = 1")
    .drop("_ord", "_ingested_at")
    .withColumn("_atualizado_na_silver", F.current_timestamp())
    .select(*COLUNAS)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Data Quality (4 regras baseadas nos dados reais da Bronze)
# MAGIC
# MAGIC Antes de escrever as regras, inspecionamos a Bronze das 5 capitais em 2025:
# MAGIC - Curitiba registrou `0,5 °C` (frio real no Sul) e São Paulo/Brasília registraram `11%` e `13%` de umidade (ar seco real).
# MAGIC - Por isso, os limites físicos de bloqueio respeitam a realidade climática brasileira e **não descartam extremos legítimos**.
# MAGIC
# MAGIC | Regra | Condição de violação | Ação decidida por escrito |
# MAGIC |---|---|---|
# MAGIC | **DQ1 · Chave e medidas críticas** | Chave ou medida climática nula, ou chave `(cidade, medicao_em_utc)` duplicada | **Falha o Job** (`raise ValueError`) |
# MAGIC | **DQ2 · Data no futuro** | `medicao_em_utc > current_timestamp()` | **Falha o Job** (`raise ValueError`) — camada é histórico observado |
# MAGIC | **DQ3 · Limites físicos plausíveis** | `temperatura_c` fora de `[-15, 55]`, `umidade_pct` fora de `[0, 100]`, `precipitacao_mm < 0` ou `vento_kmh < 0` | **Falha o Job** (`raise ValueError`) |
# MAGIC | **DQ4 · Eventos climáticos extremos** | `temperatura_c >= 35°C`, `precipitacao_mm >= 10mm/h` ou `umidade_pct <= 15%` | **Mantém na Silver e marca** em `alerta_extremo` (dado real relevante para o negócio) |

# COMMAND ----------

dq = origem.agg(
    F.count("*").alias("total"),
    F.countDistinct("cidade", "medicao_em_utc").alias("chaves_distintas"),
    F.count_if(
        F.col("cidade").isNull()
        | F.col("medicao_em_utc").isNull()
        | F.col("temperatura_c").isNull()
        | F.col("umidade_pct").isNull()
        | F.col("precipitacao_mm").isNull()
        | F.col("vento_kmh").isNull()
    ).alias("dq1_nulos"),
    F.count_if(F.col("medicao_em_utc") > F.current_timestamp()).alias("dq2_futuro"),
    F.count_if(
        (F.col("temperatura_c") < -15.0) | (F.col("temperatura_c") > 55.0)
        | (F.col("umidade_pct") < 0) | (F.col("umidade_pct") > 100)
        | (F.col("precipitacao_mm") < 0.0)
        | (F.col("vento_kmh") < 0.0)
    ).alias("dq3_fisica"),
    F.count_if(F.col("alerta_extremo") != "normal").alias("dq4_extremos_marcados"),
).first()

dq1_duplicatas = dq.total - dq.chaves_distintas

print(f"=== DATA QUALITY ({CIDADE}) ===")
print(f"  DQ1 (nulos críticos / duplicatas): {dq.dq1_nulos} nulos, {dq1_duplicatas} duplicatas -> ação: FALHAR SE > 0")
print(f"  DQ2 (datas no futuro):             {dq.dq2_futuro} -> ação: FALHAR SE > 0")
print(f"  DQ3 (fora de faixa física):        {dq.dq3_fisica} -> ação: FALHAR SE > 0")
print(f"  DQ4 (eventos extremos reais):      {dq.dq4_extremos_marcados} -> ação: MARCAR em alerta_extremo e MANTER")

if dq.dq1_nulos > 0 or dq1_duplicatas > 0:
    raise ValueError(f"DQ1 falhou em {CIDADE}: {dq.dq1_nulos} nulos, {dq1_duplicatas} duplicatas")
if dq.dq2_futuro > 0:
    raise ValueError(f"DQ2 falhou em {CIDADE}: {dq.dq2_futuro} medições com data no futuro")
if dq.dq3_fisica > 0:
    raise ValueError(f"DQ3 falhou em {CIDADE}: {dq.dq3_fisica} medições fora da faixa física plausível")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Decisão de escopo (por escrito, com contagem de linhas)
# MAGIC Todas as horas permanecem na Silver — inclusive horas sem chuva (`precipitacao_mm = 0`), pois a ausência de chuva compõe a média mensal e a contagem de dias secos.

# COMMAND ----------

display(
    origem.groupBy("cidade", "condicao_tempo")
          .count()
          .orderBy(F.desc("count"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · MERGE idempotente por `(cidade, medicao_em_utc)` e `_hash_medicao`

# COMMAND ----------

origem.createOrReplaceTempView("origem_clima")

resultado_merge = spark.sql(f"""
    MERGE INTO {SILVER} AS t
    USING origem_clima AS s
    ON t.cidade = '{CIDADE}'
       AND t.cidade = s.cidade
       AND t.medicao_em_utc = s.medicao_em_utc
    WHEN MATCHED AND s._hash_medicao <> t._hash_medicao THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

display(resultado_merge)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Conferência Silver vs Bronze

# COMMAND ----------

display(spark.sql(f"""
    SELECT '{CIDADE}'                                            AS cidade,
           (SELECT sum(size(hourly.time)) FROM {BRONZE})         AS horas_na_bronze,
           count(*)                                              AS linhas_na_silver,
           count(DISTINCT medicao_em_utc)                        AS horas_distintas,
           count_if(alerta_extremo != 'normal')                  AS alertas_extremos
    FROM {SILVER}
    WHERE cidade = '{CIDADE}'
"""))
