from prefect import flow, get_run_logger, task

from src.config import (
    MARGEM_ALERTA,
    PREVISAO_ALERTA_MM,
    carregar_carteira,
    data_hoje_sp,
)
from src.db import buscar_coleta, salvar_decisoes


@task(name="carregar-dados-coleta")
def carregar_dados_coleta_task(data_referencia: str) -> dict[str, dict]:
    dados = buscar_coleta(data_referencia)
    if not dados:
        raise RuntimeError(
            f"Nenhum registro de coleta encontrado para a data {data_referencia}."
        )
    return dados


@task(name="avaliar-apolices")
def avaliar_apolices_task(dados_coleta: dict[str, dict]) -> list[dict]:
    apolices = carregar_carteira()
    decisoes = []

    for ap in apolices:
        mun = ap["municipio"]
        clima = dados_coleta.get(mun)

        if clima is None:
            decisoes.append(
                {
                    **ap,
                    "chuva_acumulada_30d": None,
                    "chuva_prevista_7d": None,
                    "classificacao": "conferencia_manual",
                    "valor_indenizacao": 0.0,
                    "motivo": "Municipio ausente na coleta do dia",
                }
            )
            continue

        status = clima["status"]
        acumulado = clima["chuva_acumulada_30d"]
        previsto = clima["chuva_prevista_7d"]
        limite = ap["limite_chuva_mm"]

        if status in ("suspeito", "falha"):
            if status == "suspeito":
                motivo = (
                    f"Divergencia de temperatura entre fontes "
                    f"({clima['diferenca_temp']:.2f} C)"
                )
            else:
                motivo = f"Falha na coleta: {clima.get('erro') or 'erro nao informado'}"

            decisoes.append(
                {
                    **ap,
                    "chuva_acumulada_30d": acumulado,
                    "chuva_prevista_7d": previsto,
                    "classificacao": "conferencia_manual",
                    "valor_indenizacao": 0.0,
                    "motivo": motivo,
                }
            )
        elif acumulado < limite:
            indenizacao = round(ap["valor_segurado"] * ap["fator"], 2)
            decisoes.append(
                {
                    **ap,
                    "chuva_acumulada_30d": acumulado,
                    "chuva_prevista_7d": previsto,
                    "classificacao": "indenizacao",
                    "valor_indenizacao": indenizacao,
                    "motivo": f"Chuva acumulada ({acumulado:.1f} mm) abaixo do limite ({limite:.1f} mm)",
                }
            )
        elif limite <= acumulado <= (MARGEM_ALERTA * limite) and previsto < PREVISAO_ALERTA_MM:
            decisoes.append(
                {
                    **ap,
                    "chuva_acumulada_30d": acumulado,
                    "chuva_prevista_7d": previsto,
                    "classificacao": "alerta",
                    "valor_indenizacao": 0.0,
                    "motivo": (
                        f"Proximo ao gatilho ({acumulado:.1f} mm vs limite {limite:.1f} mm) "
                        f"e previsao de {previsto:.1f} mm nos proximos 7 dias"
                    ),
                }
            )
        else:
            decisoes.append(
                {
                    **ap,
                    "chuva_acumulada_30d": acumulado,
                    "chuva_prevista_7d": previsto,
                    "classificacao": "normal",
                    "valor_indenizacao": 0.0,
                    "motivo": "Dentro dos parametros normais",
                }
            )

    return decisoes


@task(name="salvar-decisoes-auditoria")
def salvar_decisoes_task(data_referencia: str, decisoes: list[dict]) -> None:
    salvar_decisoes(data_referencia, decisoes)


@flow(name="calculo-indenizacao")
def calculo_indenizacao(data_referencia: str | None = None) -> dict:
    logger = get_run_logger()
    data_ref = data_referencia or data_hoje_sp()
    logger.info("Iniciando calculo de indenizacoes para %s.", data_ref)

    dados_coleta = carregar_dados_coleta_task(data_ref)
    decisoes = avaliar_apolices_task(dados_coleta)
    salvar_decisoes_task(data_ref, decisoes)

    indenizacoes = [d for d in decisoes if d["classificacao"] == "indenizacao"]
    alertas = [d for d in decisoes if d["classificacao"] == "alerta"]
    manuais = [d for d in decisoes if d["classificacao"] == "conferencia_manual"]
    normais = [d for d in decisoes if d["classificacao"] == "normal"]

    total_pagar = round(sum(d["valor_indenizacao"] for d in indenizacoes), 2)

    logger.info("--- INDENIZACOES (%d apolices | Total: R$ %.2f) ---", len(indenizacoes), total_pagar)
    for d in indenizacoes:
        logger.info(
            "  %s | %s (%s) | acumulado=%.1f mm < limite=%.1f mm | indenizacao=R$ %.2f",
            d["apolice"],
            d["municipio"],
            d["cultura"],
            d["chuva_acumulada_30d"],
            d["limite_chuva_mm"],
            d["valor_indenizacao"],
        )

    logger.info("--- ALERTAS (%d apolices) ---", len(alertas))
    for d in alertas:
        logger.warning(
            "  %s | %s (%s) | acumulado=%.1f mm (limite=%.1f mm) | previsao_7d=%.1f mm",
            d["apolice"],
            d["municipio"],
            d["cultura"],
            d["chuva_acumulada_30d"],
            d["limite_chuva_mm"],
            d["chuva_prevista_7d"],
        )

    logger.info("--- CONFERENCIA MANUAL (%d apolices) ---", len(manuais))
    for d in manuais:
        logger.warning(
            "  %s | %s (%s) | motivo=%s",
            d["apolice"],
            d["municipio"],
            d["cultura"],
            d["motivo"],
        )

    logger.info(
        "Resumo final (%s): %d indenizacoes, %d alertas, %d conferencia manual, %d normais.",
        data_ref,
        len(indenizacoes),
        len(alertas),
        len(manuais),
        len(normais),
    )

    return {
        "data_referencia": data_ref,
        "indenizacoes": len(indenizacoes),
        "alertas": len(alertas),
        "conferencia_manual": len(manuais),
        "normais": len(normais),
        "valor_total": total_pagar,
    }


if __name__ == "__main__":
    calculo_indenizacao()
