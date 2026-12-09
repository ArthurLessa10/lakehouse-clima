# Databricks notebook source
# MAGIC %md
# MAGIC # 01_bronze_ingestao · clima horário da API Open-Meteo até a Bronze
# MAGIC
# MAGIC **Projeto Final · Lakehouse Climático (`clima`)**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `cidade` (`manaus`, `salvador`, `brasilia`, `sao_paulo`, `curitiba`) · `ano` (`2025`) · `extrair` (`sim` ou `nao`) |
# MAGIC | **Entra** | API histórica Open-Meteo (`https://archive-api.open-meteo.com/v1/archive`), dados horários em UTC |
# MAGIC | **Sai** | `/Volumes/clima/bronze/landing/clima/<cidade>/ano=AAAA/mes=MM.json` e `clima.bronze.<cidade>_raw` |
# MAGIC | **Memória** | `/Volumes/clima/bronze/checkpoints/clima/<cidade>` — um checkpoint isolado por cidade |
# MAGIC | **Regra** | **um único notebook de Bronze**: nova cidade = nova entrada em `CIDADES`, nunca um notebook copiado |

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS clima;
# MAGIC CREATE SCHEMA  IF NOT EXISTS clima.bronze;
# MAGIC CREATE VOLUME  IF NOT EXISTS clima.bronze.landing;
# MAGIC CREATE VOLUME  IF NOT EXISTS clima.bronze.checkpoints;

# COMMAND ----------

import calendar
import os
import time

import requests
from pyspark.sql import functions as F

API_URL = "https://archive-api.open-meteo.com/v1/archive"
VARIAVEIS_HORARIAS = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
]

# 1 capital de cada uma das 5 regiões do Brasil
CIDADES = {
    "manaus":    {"nome": "Manaus",    "uf": "AM", "regiao": "Norte",        "lat": -3.1190,  "lon": -60.0217},
    "salvador":  {"nome": "Salvador",  "uf": "BA", "regiao": "Nordeste",     "lat": -12.9714, "lon": -38.5014},
    "brasilia":  {"nome": "Brasília",  "uf": "DF", "regiao": "Centro-Oeste", "lat": -15.7939, "lon": -47.8828},
    "sao_paulo": {"nome": "São Paulo", "uf": "SP", "regiao": "Sudeste",      "lat": -23.5505, "lon": -46.6333},
    "curitiba":  {"nome": "Curitiba",  "uf": "PR", "regiao": "Sul",          "lat": -25.4284, "lon": -49.2733},
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros (tudo deriva de `cidade`)
# MAGIC Ninguém escolhe caminho da landing, checkpoint nem nome de tabela à mão — tudo nasce do widget `cidade`.

# COMMAND ----------

dbutils.widgets.dropdown("cidade", "sao_paulo", list(CIDADES))
dbutils.widgets.text("ano", "2025")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

CIDADE  = dbutils.widgets.get("cidade")
ANO     = int(dbutils.widgets.get("ano"))
EXTRAIR = dbutils.widgets.get("extrair") == "sim"

if CIDADE not in CIDADES:
    raise ValueError(f"Cidade inválida: '{CIDADE}'. Opções: {list(CIDADES)}")

cfg     = CIDADES[CIDADE]
LANDING = f"/Volumes/clima/bronze/landing/clima/{CIDADE}"
CKPT    = f"/Volumes/clima/bronze/checkpoints/clima/{CIDADE}"
TABELA  = f"clima.bronze.{CIDADE}_raw"

print(f"cidade={CIDADE} ({cfg['nome']}/{cfg['uf']} - {cfg['regiao']})  ano={ANO}  extrair={EXTRAIR}")
print(f"  landing -> {LANDING}/ano={ANO}/")
print(f"  tabela  -> {TABELA}")
print(f"  ckpt    -> {CKPT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Extração genérica: API Open-Meteo → landing
# MAGIC Cada mês é baixado como um arquivo JSON completo e conferido antes de ser gravado:
# MAGIC 1. `len(hourly["time"])` precisa bater exatamente com `dias_do_mes * 24` horas;
# MAGIC 2. Todas as variáveis horárias precisam ter exatamente o mesmo comprimento de `hourly["time"]`.

# COMMAND ----------

def chamar_api(params, tentativas=6):
    for i in range(tentativas):
        r = requests.get(API_URL, params=params, timeout=60)
        if r.status_code == 429 or r.status_code >= 500:
            espera = 2 ** (i + 1)
            print(f"  HTTP {r.status_code}, nova tentativa em {espera}s...")
            time.sleep(espera)
            continue
        r.raise_for_status()
        return r
    r.raise_for_status()


def extrair_mes(cfg, ano, mes):
    ultimo_dia = calendar.monthrange(ano, mes)[1]
    esperado = ultimo_dia * 24
    params = {
        "latitude": cfg["lat"],
        "longitude": cfg["lon"],
        "start_date": f"{ano}-{mes:02d}-01",
        "end_date": f"{ano}-{mes:02d}-{ultimo_dia:02d}",
        "hourly": ",".join(VARIAVEIS_HORARIAS),
        "timezone": "UTC",
    }
    resposta = chamar_api(params)
    payload = resposta.json()
    hourly = payload.get("hourly", {})
    recebidos = len(hourly.get("time", []))

    if recebidos != esperado:
        raise ValueError(f"{ano}-{mes:02d}: esperado {esperado} horas, API retornou {recebidos}")

    for var in VARIAVEIS_HORARIAS:
        n_var = len(hourly.get(var, []))
        if n_var != recebidos:
            raise ValueError(f"{ano}-{mes:02d}: variável '{var}' veio com {n_var} itens (esperado {recebidos})")

    destino = f"{LANDING}/ano={ano}/mes={mes:02d}.json"
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    with open(destino, "wb") as f:
        f.write(resposta.content)
    return recebidos


def extrair_ano(cfg, ano):
    falhas, total = [], 0
    for mes in range(1, 13):
        try:
            n = extrair_mes(cfg, ano, mes)
            total += n
            print(f"✓ {CIDADE} {ano}-{mes:02d}  {n:>4} horas")
        except Exception as erro:
            falhas.append((f"{ano}-{mes:02d}", str(erro)))
            print(f"✗ {CIDADE} {ano}-{mes:02d}  {erro}")
        time.sleep(0.5)
    esperado_ano = (366 if calendar.isleap(ano) else 365) * 24
    print(f"total {CIDADE} {ano}: {total:,} / {esperado_ano:,} horas".replace(",", "."))
    if falhas:
        raise Exception(f"{len(falhas)} mês(es) falharam: {falhas}")
    if total != esperado_ano:
        raise ValueError(f"Total anual {total} difere do esperado {esperado_ano}")

# COMMAND ----------

if EXTRAIR:
    extrair_ano(cfg, ANO)
else:
    print("extrair=nao: reaproveitando arquivos já presentes na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Carga genérica: landing → Bronze (Auto Loader)
# MAGIC Um checkpoint exclusivo por cidade (`checkpoints/clima/<cidade>`) garante idempotência:
# MAGIC rodar de novo com os mesmos arquivos grava **zero linhas novas**.

# COMMAND ----------

def carregar_bronze(landing, tabela, ckpt):
    antes = spark.table(tabela).count() if spark.catalog.tableExists(tabela) else 0
    (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("multiLine", "true")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaLocation", f"{ckpt}/_schema")
            .option("cloudFiles.partitionColumns", "ano")
            .load(landing + "/")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        .writeStream
            .option("checkpointLocation", ckpt)
            .trigger(availableNow=True)
            .toTable(tabela)
    ).awaitTermination()

    r = (spark.table(tabela)
            .agg(
                F.count("*").alias("linhas"),
                F.sum(F.size("hourly.time")).alias("horas"),
            )
            .first())
    novas = r.linhas - antes
    print(f"{tabela}: +{novas} novas | total={r.linhas} meses | {r.horas:,} horas".replace(",", "."))
    return novas


carregar_bronze(LANDING, TABELA, CKPT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferência da Bronze (meses e horas por arquivo)

# COMMAND ----------

display(spark.sql(f"""
    SELECT regexp_extract(_source_file, 'mes=([0-9]+)', 1) AS mes,
           size(hourly.time)                              AS horas_na_bronze,
           size(hourly.temperature_2m)                    AS temps_na_bronze,
           size(hourly.time) = size(hourly.temperature_2m) AS bate
    FROM {TABELA}
    ORDER BY mes
"""))
