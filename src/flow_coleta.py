from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from prefect.task_runners import ThreadPoolTaskRunner

from src.clima import consultar_open_meteo, consultar_openweathermap
from src.config import (
    DIFERENCA_TEMP_MAX_C,
    OWM_SECRET_BLOCK,
    TAXA_FALHA_MAX,
    carregar_carteira,
    data_hoje_sp,
    municipios_unicos,
)
from src.db import salvar_coleta


def _sanitizar_erro(texto: str) -> str:
    if "appid=" in texto:
        return "Erro na consulta da API OpenWeatherMap (detalhes omitidos por seguranca)"
    return texto


@task(name="carregar-municipios")
def carregar_municipios_task() -> list[dict]:
    apolices = carregar_carteira()
    municipios = municipios_unicos(apolices)
    logger = get_run_logger()
    logger.info(
        "Carteira carregada: %d apolices em %d municipios unicos.",
        len(apolices),
        len(municipios),
    )
    return municipios


@task(
    name="capturar-clima-municipio",
    retries=2,
    retry_delay_seconds=5,
    task_run_name="coleta-{municipio[municipio]}",
)
def capturar_clima_municipio(municipio: dict) -> dict:
    nome = municipio["municipio"]
    lat = municipio["latitude"]
    lon = municipio["longitude"]

    secret_block = Secret.load(OWM_SECRET_BLOCK)
    api_key = secret_block.get()
    if not api_key or not str(api_key).strip():
        raise RuntimeError(f"Secret Block '{OWM_SECRET_BLOCK}' esta vazio")

    dados_om = consultar_open_meteo(lat, lon, nome)
    temp_owm = consultar_openweathermap(lat, lon, nome, str(api_key).strip())

    diferenca = round(abs(dados_om["temp_open_meteo"] - temp_owm), 2)
    status = "suspeito" if diferenca > DIFERENCA_TEMP_MAX_C else "ok"

    return {
        "municipio": nome,
        "uf": municipio["uf"],
        "latitude": lat,
        "longitude": lon,
        "chuva_acumulada_30d": dados_om["chuva_acumulada_30d"],
        "chuva_prevista_7d": dados_om["chuva_prevista_7d"],
        "temp_open_meteo": dados_om["temp_open_meteo"],
        "temp_owm": temp_owm,
        "diferenca_temp": diferenca,
        "status": status,
        "erro": None,
    }


@task(name="salvar-coleta-auditoria")
def salvar_coleta_task(data_referencia: str, registros: list[dict]) -> None:
    salvar_coleta(data_referencia, registros)


@flow(
    name="coleta-climatica",
    task_runner=ThreadPoolTaskRunner(max_workers=10),
)
def coleta_climatica(data_referencia: str | None = None) -> str:
    logger = get_run_logger()
    data_ref = data_referencia or data_hoje_sp()
    logger.info("Iniciando coleta climatica para a data de referencia %s.", data_ref)

    municipios = carregar_municipios_task()
    total = len(municipios)

    # Dispara todas as capturas em paralelo usando o TaskRunner do Prefect
    futuros = [(mun, capturar_clima_municipio.submit(mun)) for mun in municipios]

    resultados = []
    suspeitos = []
    falhas = []

    for mun, futuro in futuros:
        futuro.wait()
        estado = futuro.state

        if estado.is_completed():
            reg = estado.result()
            resultados.append(reg)
            if reg["status"] == "suspeito":
                suspeitos.append(reg)
                logger.warning(
                    "Municipio SUSPEITO: %s | Open-Meteo=%.2f C | OWM=%.2f C | diff=%.2f C (> %.1f C)",
                    reg["municipio"],
                    reg["temp_open_meteo"],
                    reg["temp_owm"],
                    reg["diferenca_temp"],
                    DIFERENCA_TEMP_MAX_C,
                )
        else:
            motivo = _sanitizar_erro(estado.message or "Falha desconhecida na captura")
            reg_falha = {
                "municipio": mun["municipio"],
                "uf": mun["uf"],
                "latitude": mun["latitude"],
                "longitude": mun["longitude"],
                "chuva_acumulada_30d": None,
                "chuva_prevista_7d": None,
                "temp_open_meteo": None,
                "temp_owm": None,
                "diferenca_temp": None,
                "status": "falha",
                "erro": motivo,
            }
            resultados.append(reg_falha)
            falhas.append(reg_falha)
            logger.error("Falha na captura de %s: %s", mun["municipio"], motivo)

    taxa_falha = len(falhas) / total if total else 0.0
    logger.info(
        "Resumo da coleta (%s): %d municipios | %d ok | %d suspeitos | %d falhas (%.1f%%).",
        data_ref,
        total,
        total - len(suspeitos) - len(falhas),
        len(suspeitos),
        len(falhas),
        taxa_falha * 100,
    )

    if taxa_falha > TAXA_FALHA_MAX:
        raise RuntimeError(
            f"Coleta abortada: {len(falhas)} de {total} municipios falharam "
            f"({taxa_falha * 100:.1f}% > {TAXA_FALHA_MAX * 100:.0f}%)."
        )

    salvar_coleta_task(data_ref, resultados)
    logger.info("Dados de coleta gravados no banco de auditoria para %s.", data_ref)
    return data_ref


if __name__ == "__main__":
    coleta_climatica()
