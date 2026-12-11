import requests

from src.config import data_hoje_sp

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OWM_URL = "https://api.openweathermap.org/data/2.5/weather"


def consultar_open_meteo(lat: float, lon: float, municipio: str, timeout: int = 15) -> dict:
    params = {
        "latitude": lat,
        "longitude": lon,
        "past_days": 30,
        "forecast_days": 7,
        "daily": "precipitation_sum",
        "current": "temperature_2m",
        "timezone": "America/Sao_Paulo",
    }

    try:
        resp = requests.get(OPEN_METEO_URL, params=params, timeout=timeout)
    except requests.RequestException as exc:
        raise RuntimeError(
            f"Erro de conexao ao consultar Open-Meteo para {municipio}: {type(exc).__name__}"
        ) from None

    if resp.status_code != 200:
        raise RuntimeError(
            f"Open-Meteo retornou HTTP {resp.status_code} para {municipio}"
        )

    dados = resp.json()
    daily = dados.get("daily", {})
    datas = daily.get("time", [])
    chuvas = daily.get("precipitation_sum", [])
    temp_atual = dados.get("current", {}).get("temperature_2m")

    if not datas or not chuvas or len(datas) != len(chuvas) or temp_atual is None:
        raise RuntimeError(f"Resposta incompleta do Open-Meteo para {municipio}")

    hoje = data_hoje_sp()
    passado = [val for dt, val in zip(datas, chuvas) if dt < hoje]
    previsao = [val for dt, val in zip(datas, chuvas) if dt >= hoje]

    if not passado or not previsao:
        passado = chuvas[:30]
        previsao = chuvas[30:37]

    chuva_acumulada_30d = round(sum(float(v) for v in passado if v is not None), 2)
    chuva_prevista_7d = round(sum(float(v) for v in previsao if v is not None), 2)

    return {
        "chuva_acumulada_30d": chuva_acumulada_30d,
        "chuva_prevista_7d": chuva_prevista_7d,
        "temp_open_meteo": round(float(temp_atual), 2),
    }


def consultar_openweathermap(
    lat: float,
    lon: float,
    municipio: str,
    api_key: str,
    timeout: int = 15,
) -> float:
    params = {
        "lat": lat,
        "lon": lon,
        "appid": api_key,
        "units": "metric",
    }

    try:
        resp = requests.get(OWM_URL, params=params, timeout=timeout)
    except requests.RequestException as exc:
        raise RuntimeError(
            f"Erro de conexao ao consultar OpenWeatherMap para {municipio}: {type(exc).__name__}"
        ) from None

    # Nao usar raise_for_status() para nao vazar a URL com a API key no traceback/log
    if resp.status_code != 200:
        raise RuntimeError(
            f"OpenWeatherMap retornou HTTP {resp.status_code} para {municipio}"
        )

    dados = resp.json()
    temp = dados.get("main", {}).get("temp")
    if temp is None:
        raise RuntimeError(f"Resposta sem temperatura no OpenWeatherMap para {municipio}")

    return round(float(temp), 2)
