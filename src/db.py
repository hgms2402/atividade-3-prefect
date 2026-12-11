import psycopg
from psycopg.rows import dict_row

from src.config import AGRO_DATABASE_URL


def salvar_coleta(data_referencia: str, registros: list[dict]) -> None:
    sql = """
        INSERT INTO coleta_municipios (
            data_referencia,
            municipio,
            uf,
            latitude,
            longitude,
            chuva_acumulada_30d,
            chuva_prevista_7d,
            temp_open_meteo,
            temp_owm,
            diferenca_temp,
            status,
            erro,
            coletado_em
        )
        VALUES (
            %(data_referencia)s,
            %(municipio)s,
            %(uf)s,
            %(latitude)s,
            %(longitude)s,
            %(chuva_acumulada_30d)s,
            %(chuva_prevista_7d)s,
            %(temp_open_meteo)s,
            %(temp_owm)s,
            %(diferenca_temp)s,
            %(status)s,
            %(erro)s,
            NOW()
        )
        ON CONFLICT (data_referencia, municipio) DO UPDATE SET
            uf = EXCLUDED.uf,
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            chuva_acumulada_30d = EXCLUDED.chuva_acumulada_30d,
            chuva_prevista_7d = EXCLUDED.chuva_prevista_7d,
            temp_open_meteo = EXCLUDED.temp_open_meteo,
            temp_owm = EXCLUDED.temp_owm,
            diferenca_temp = EXCLUDED.diferenca_temp,
            status = EXCLUDED.status,
            erro = EXCLUDED.erro,
            coletado_em = NOW();
    """
    linhas = [{**reg, "data_referencia": data_referencia} for reg in registros]

    with psycopg.connect(AGRO_DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, linhas)
        conn.commit()


def buscar_coleta(data_referencia: str) -> dict[str, dict]:
    sql = """
        SELECT
            data_referencia,
            municipio,
            uf,
            latitude,
            longitude,
            chuva_acumulada_30d,
            chuva_prevista_7d,
            temp_open_meteo,
            temp_owm,
            diferenca_temp,
            status,
            erro,
            coletado_em
        FROM coleta_municipios
        WHERE data_referencia = %s
        ORDER BY municipio;
    """
    with psycopg.connect(AGRO_DATABASE_URL, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (data_referencia,))
            rows = cur.fetchall()
    return {row["municipio"]: row for row in rows}


def salvar_decisoes(data_referencia: str, decisoes: list[dict]) -> None:
    sql = """
        INSERT INTO decisao_apolices (
            data_referencia,
            apolice,
            municipio,
            uf,
            cultura,
            limite_chuva_mm,
            valor_segurado,
            fator,
            chuva_acumulada_30d,
            chuva_prevista_7d,
            classificacao,
            valor_indenizacao,
            motivo,
            calculado_em
        )
        VALUES (
            %(data_referencia)s,
            %(apolice)s,
            %(municipio)s,
            %(uf)s,
            %(cultura)s,
            %(limite_chuva_mm)s,
            %(valor_segurado)s,
            %(fator)s,
            %(chuva_acumulada_30d)s,
            %(chuva_prevista_7d)s,
            %(classificacao)s,
            %(valor_indenizacao)s,
            %(motivo)s,
            NOW()
        )
        ON CONFLICT (data_referencia, apolice) DO UPDATE SET
            municipio = EXCLUDED.municipio,
            uf = EXCLUDED.uf,
            cultura = EXCLUDED.cultura,
            limite_chuva_mm = EXCLUDED.limite_chuva_mm,
            valor_segurado = EXCLUDED.valor_segurado,
            fator = EXCLUDED.fator,
            chuva_acumulada_30d = EXCLUDED.chuva_acumulada_30d,
            chuva_prevista_7d = EXCLUDED.chuva_prevista_7d,
            classificacao = EXCLUDED.classificacao,
            valor_indenizacao = EXCLUDED.valor_indenizacao,
            motivo = EXCLUDED.motivo,
            calculado_em = NOW();
    """
    linhas = [{**dec, "data_referencia": data_referencia} for dec in decisoes]

    with psycopg.connect(AGRO_DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, linhas)
        conn.commit()
