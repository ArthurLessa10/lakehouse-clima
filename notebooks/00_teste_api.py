# Databricks notebook source
import json
import requests

r = requests.get(
    "https://archive-api.open-meteo.com/v1/archive",
    params={
        "latitude": -23.5505,
        "longitude": -46.6333,
        "start_date": "2025-01-01",
        "end_date": "2025-01-31",
        "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,weather_code",
        "timezone": "UTC",
    },
    timeout=30,
)

dados = r.json()
resumo = {
    "status": r.status_code,
    "chaves_topo": list(dados.keys()),
    "horas_jan_2025": len(dados.get("hourly", {}).get("time", [])),
    "primeira_hora": dados.get("hourly", {}).get("time", [None])[0],
    "ultima_hora": dados.get("hourly", {}).get("time", [None])[-1],
    "exemplo_temp": dados.get("hourly", {}).get("temperature_2m", [None])[:3],
}
print(json.dumps(resumo, indent=2))
dbutils.notebook.exit(json.dumps(resumo))
