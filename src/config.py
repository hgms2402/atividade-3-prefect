import csv
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

TZ_SP = ZoneInfo("America/Sao_Paulo")

CARTEIRA_PATH = Path(os.getenv("CARTEIRA_PATH", "/app/carteira.csv"))
AGRO_DATABASE_URL = os.getenv(
    "AGRO_DATABASE_URL",
    "postgresql://prefect:prefect_password@postgres:5432/calango_agro",
)
OWM_SECRET_BLOCK = os.getenv("OWM_SECRET_BLOCK", "openweathermap-api-key")

DIFERENCA_TEMP_MAX_C = 3.0
TAXA_FALHA_MAX = 0.20
MARGEM_ALERTA = 1.20
PREVISAO_ALERTA_MM = 5.0


def data_hoje_sp() -> str:
    return datetime.now(TZ_SP).date().isoformat()


def carregar_carteira(caminho: Path = CARTEIRA_PATH) -> list[dict]:
    apolices = []
    with caminho.open("r", encoding="utf-8", newline="") as arquivo:
        leitor = csv.DictReader(arquivo)
        for linha in leitor:
            apolices.append(
                {
                    "apolice": linha["apolice"].strip(),
                    "municipio": linha["municipio"].strip(),
                    "uf": linha["uf"].strip(),
                    "latitude": float(linha["latitude"]),
                    "longitude": float(linha["longitude"]),
                    "cultura": linha["cultura"].strip(),
                    "limite_chuva_mm": float(linha["limite_chuva_mm"]),
                    "valor_segurado": float(linha["valor_segurado"]),
                    "fator": float(linha["fator"]),
                }
            )
    return apolices


def municipios_unicos(apolices: list[dict]) -> list[dict]:
    vistos = set()
    resultado = []
    for apolice in apolices:
        nome = apolice["municipio"]
        if nome in vistos:
            continue
        vistos.add(nome)
        resultado.append(
            {
                "municipio": nome,
                "uf": apolice["uf"],
                "latitude": apolice["latitude"],
                "longitude": apolice["longitude"],
            }
        )
    return resultado
