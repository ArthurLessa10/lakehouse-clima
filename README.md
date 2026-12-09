# Lakehouse Climático — Brasil 2025 (`clima`)

Projeto final da trilha **Engenheiro de Dados Pleno** (Empregadados) construído no **Databricks Free Edition** com Unity Catalog, Delta Lake, Auto Loader, PySpark, SQL e Databricks Asset Bundles (`databricks.yml`).

---

## 1. API escolhida e pergunta de negócio

- **API pública:** [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) (`https://archive-api.open-meteo.com/v1/archive`)
  - **Autenticação:** não utiliza chave de API (domínio aberto / sem segredos).
  - **Formato:** JSON com séries horárias em UTC (`temperature_2m`, `relative_humidity_2m`, `precipitation`, `wind_speed_10m`, `weather_code`).
  - **Fatia natural (parâmetro `cidade`):** 5 capitais brasileiras — uma de cada grande região do IBGE:
    - `manaus` (AM · Norte)
    - `salvador` (BA · Nordeste)
    - `brasilia` (DF · Centro-Oeste)
    - `sao_paulo` (SP · Sudeste)
    - `curitiba` (PR · Sul)
  - **Recorte temporal:** ano completo de **2025** (12 arquivos mensais por capital = 60 arquivos JSON = **43.800 horas** medidas).

- **Pergunta de negócio:**
  > *Como variaram temperatura, chuva, umidade e eventos climáticos extremos (calor extremo ≥ 35 °C, chuva forte ≥ 10 mm/h e ar seco crítico ≤ 15%) nas 5 regiões do Brasil ao longo de 2025, por cidade e por mês?*

---

## 2. Arquitetura do Lakehouse

Catálogo dedicado no Unity Catalog: **`clima`**

```text
API Open-Meteo (/v1/archive, 12 meses x 5 capitais = 60 chamadas)
   │  [notebooks/01_bronze_ingestao.py — parametrizado por cidade, ano, extrair]
   ▼
Landing (Volume gerenciado)
   /Volumes/clima/bronze/landing/clima/<cidade>/ano=2025/mes=MM.json
   │  Auto Loader (cloudFiles, 1 checkpoint isolado por cidade)
   ▼
Bronze (5 tabelas Delta — 1 linha por mês, payload bruto + metadados)
   clima.bronze.{manaus, salvador, brasilia, sao_paulo, curitiba}_raw
   │  [notebooks/02_silver.py — explode, contrato, 4 regras DQ, MERGE idempotente]
   ▼
Silver (tabela Delta unificada com Change Data Feed)
   clima.silver.medicoes_horarias  (43.800 linhas · chave: (cidade, medicao_em_utc))
   │  [notebooks/03_gold.py — SQL CREATE OR REPLACE + conferência contra a Silver]
   ▼
Gold (3 tabelas analíticas)
   ├── clima.gold.clima_mensal_por_cidade            (60 linhas)
   ├── clima.gold.ranking_extremos_por_cidade        (5 linhas)
   └── clima.gold.distribuicao_condicoes_por_cidade  (20 linhas)
```

---

## 3. Decisões de Engenharia (grão, chave, versão e escopo)

| Dimensão | Decisão adotada | Justificativa |
|---|---|---|
| **Parametrização da Bronze** | 1 único notebook (`01_bronze_ingestao.py`) com widgets `cidade`, `ano` e `extrair` | Caminho na `landing`, `checkpoint` e tabela Delta derivam automaticamente de `cidade`, eliminando risco de `LOCATION_OVERLAP` entre checkpoints |
| **Grão da Silver** | 1 linha = 1 medição horária em UTC de 1 capital | Explode via `arrays_zip` + `explode` transforma 12 arquivos mensais em exatamente 8.760 horas por capital |
| **Chave da Silver** | `(cidade, medicao_em_utc)` (`PRIMARY KEY` informativa + `ON` do `MERGE`) | Chave composta 100% estável; `medicao_em_utc` sozinha se repete nas 5 capitais |
| **Critério de versão no `MERGE`** | `_hash_medicao` (`SHA-256` das 5 variáveis climáticas) | A Open-Meteo Archive não publica `updated_at` por hora. O hash compara o conteúdo real: atualiza apenas se a fonte revisar alguma medição histórica e mexe em **0 linhas** quando nada muda |
| **Escopo na Silver** | Todas as 43.800 horas são mantidas (inclusive horas com `precipitacao_mm = 0`) | A ausência de chuva faz parte do histórico climático e compõe médias mensais e contagem de horas secas. Distribuição observada por `condicao_tempo`: Nublado `23.265` (53,1%), Garoa `9.636` (22,0%), Céu limpo `9.389` (21,4%), Chuva `1.510` (3,4%) |
| **Ordem no Job (`databricks.yml`)** | 5 Bronzes em paralelo → 5 Silvers em sequência → 1 Gold | As 5 Silvers fazem `MERGE` na mesma tabela `clima.silver.medicoes_horarias`; encadear com `depends_on` evita `ConcurrentAppendException` |

---

## 4. Data Quality na Silver (regras baseadas nos dados reais)

Antes de definir as regras, a Bronze foi explorada para conhecer extremos reais de 2025: **Curitiba chegou a `0,5 °C`** e **São Paulo / Brasília chegaram a `11%` e `13%` de umidade**. Os limites físicos de bloqueio respeitam essa realidade para não descartar dado legítimo.

| Regra | O que verifica | Violações encontradas | Ação documentada no notebook |
|---|---|---:|---|
| **DQ1 · Chave e medidas críticas** | Nulos em `cidade`, `medicao_em_utc`, `temperatura_c`, `umidade_pct`, `precipitacao_mm` ou `vento_kmh`, ou duplicatas em `(cidade, medicao_em_utc)` | **0** | **Falha o Job** (`raise ValueError`) |
| **DQ2 · Data no futuro** | `medicao_em_utc > current_timestamp()` | **0** | **Falha o Job** (`raise ValueError`) — camada armazena apenas histórico observado |
| **DQ3 · Limites físicos plausíveis** | `temperatura_c` fora de `[-15, 55]`, `umidade_pct` fora de `[0, 100]`, `precipitacao_mm < 0` ou `vento_kmh < 0` | **0** | **Falha o Job** (`raise ValueError`) |
| **DQ4 · Eventos climáticos extremos** | `temperatura_c >= 35 °C` (`calor_extremo`), `precipitacao_mm >= 10 mm/h` (`chuva_forte`) ou `umidade_pct <= 15%` (`ar_seco_critico`) | **76** *(35 Brasília, 22 Manaus, 9 São Paulo, 8 Curitiba, 2 Salvador)* | **Mantém na Silver e marca** a coluna `alerta_extremo` (dado real de alto valor analítico) |

---

## 5. Conferências e Idempotência

### Conferência entre camadas (API → Landing → Bronze → Silver → Gold)

| Cidade | Esperado 2025 (365 × 24h) | Landing (arquivos) | Bronze (horas) | Silver (linhas) | Gold Mensal | Gold Extremos | Gold Condições |
|---|---:|---:|---:|---:|---:|---:|---:|
| `brasilia` | 8.760 | 12 | 8.760 | 8.760 | 8.760 | 8.760 | 8.760 |
| `curitiba` | 8.760 | 12 | 8.760 | 8.760 | 8.760 | 8.760 | 8.760 |
| `manaus` | 8.760 | 12 | 8.760 | 8.760 | 8.760 | 8.760 | 8.760 |
| `salvador` | 8.760 | 12 | 8.760 | 8.760 | 8.760 | 8.760 | 8.760 |
| `sao_paulo` | 8.760 | 12 | 8.760 | 8.760 | 8.760 | 8.760 | 8.760 |
| **Total** | **43.800** | **60** | **43.800** | **43.800** | **43.800** | **43.800** | **43.800** |

### Idempotência comprovada

- **Bronze (Auto Loader):** a 2ª execução com `extrair=nao` gravou **0 linhas novas** nas 5 tabelas (`12` arquivos / `8.760` horas mantidos em cada uma).
- **Silver (`MERGE`):** no `DESCRIBE HISTORY clima.silver.medicoes_horarias`, as versões `v1`–`v5` inseriram `8.760` linhas cada; na reexecução isolada (`v6`) e na execução completa do Job de 11 tasks (`v7`–`v11`), todos os `MERGE` registraram **`numTargetRowsInserted = 0` e `numTargetRowsUpdated = 0`**.

---

## 6. Principais achados na Gold (`ranking_extremos_por_cidade`)

| Capital | Região | Temp média | Mín / Máx (°C) | Chuva anual (mm) | Calor ≥ 35 °C | Chuva ≥ 10 mm/h | Ar seco ≤ 15% | Total alertas |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Brasília (DF) | Centro-Oeste | 22,34 °C | 12,6 / 33,6 | 1.009,6 | 0 | 4 | 31 | **35** |
| Manaus (AM) | Norte | 27,38 °C | 22,9 / 35,1 | 2.317,9 | 6 | 16 | 0 | **22** |
| São Paulo (SP) | Sudeste | 20,10 °C | 5,5 / 35,1 | 1.285,3 | 2 | 3 | 4 | **9** |
| Curitiba (PR) | Sul | 17,50 °C | 0,5 / 34,6 | 1.419,4 | 0 | 8 | 0 | **8** |
| Salvador (BA) | Nordeste | 25,46 °C | 20,5 / 31,2 | 1.530,1 | 0 | 2 | 0 | **2** |

---

## 7. Como executar com Databricks Asset Bundles

```bash
# 1. Autenticar a Databricks CLI no seu workspace
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile lakehouse

# 2. Validar e publicar o bundle (cria o Job pipeline_clima com 11 tasks)
databricks bundle validate -p lakehouse
databricks bundle deploy   -p lakehouse

# 3. Primeira carga (baixando da API)
databricks bundle run pipeline_clima -p lakehouse --params ano=2025,extrair=sim

# 4. Reexecução idempotente (usando os arquivos já na landing)
databricks bundle run pipeline_clima -p lakehouse
```

---

## 8. Estrutura do repositório

```text
lakehouse-clima/
├── databricks.yml                  # Bundle do Job pipeline_clima (11 tasks)
├── notebooks/
│   ├── 00_teste_api.py             # Teste inicial de conectividade com a Open-Meteo
│   ├── 01_bronze_ingestao.py       # Extração conferida + Auto Loader (parametrizado por cidade)
│   ├── 02_silver.py                # Contrato explícito, 4 regras DQ e MERGE por _hash_medicao
│   └── 03_gold.py                  # 3 tabelas Gold em SQL + conferência contra a Silver
├── .gitignore
└── README.md
```
