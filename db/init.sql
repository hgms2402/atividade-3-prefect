CREATE DATABASE calango_agro;

\connect calango_agro;

CREATE TABLE IF NOT EXISTS coleta_municipios (
    data_referencia DATE NOT NULL,
    municipio TEXT NOT NULL,
    uf TEXT NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    chuva_acumulada_30d DOUBLE PRECISION,
    chuva_prevista_7d DOUBLE PRECISION,
    temp_open_meteo DOUBLE PRECISION,
    temp_owm DOUBLE PRECISION,
    diferenca_temp DOUBLE PRECISION,
    status TEXT NOT NULL,
    erro TEXT,
    coletado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (data_referencia, municipio)
);

CREATE TABLE IF NOT EXISTS decisao_apolices (
    data_referencia DATE NOT NULL,
    apolice TEXT NOT NULL,
    municipio TEXT NOT NULL,
    uf TEXT NOT NULL,
    cultura TEXT NOT NULL,
    limite_chuva_mm DOUBLE PRECISION NOT NULL,
    valor_segurado DOUBLE PRECISION NOT NULL,
    fator DOUBLE PRECISION NOT NULL,
    chuva_acumulada_30d DOUBLE PRECISION,
    chuva_prevista_7d DOUBLE PRECISION,
    classificacao TEXT NOT NULL,
    valor_indenizacao DOUBLE PRECISION NOT NULL DEFAULT 0,
    motivo TEXT,
    calculado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (data_referencia, apolice)
);
