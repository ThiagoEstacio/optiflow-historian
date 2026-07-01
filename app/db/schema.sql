-- OptiFlow Historian — TimescaleDB Schema
-- Compatível com OPERA: mesmo schema que OPERA lê para contexto e treinamento

CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- ─────────────────────────────────────────────────────────────────────────────
-- Tabela principal de leituras
-- ─────────────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS process_readings (
    ts          TIMESTAMPTZ     NOT NULL,
    site_id     TEXT            NOT NULL DEFAULT '',
    device_id   TEXT            NOT NULL,
    device_type TEXT            NOT NULL DEFAULT 'GENERIC',
    tag_id      TEXT            NOT NULL,
    value       DOUBLE PRECISION NOT NULL,
    quality     TEXT            NOT NULL DEFAULT 'good',
    unit        TEXT            NOT NULL DEFAULT '',
    protocol    TEXT            NOT NULL DEFAULT ''
);

SELECT create_hypertable(
    'process_readings', 'ts',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

-- Índices para padrões de query mais comuns
CREATE INDEX IF NOT EXISTS idx_readings_device_tag_ts
    ON process_readings (device_id, tag_id, ts DESC);

CREATE INDEX IF NOT EXISTS idx_readings_site_ts
    ON process_readings (site_id, ts DESC);

CREATE INDEX IF NOT EXISTS idx_readings_type_ts
    ON process_readings (device_type, ts DESC);

-- Redis Streams entrega pelo menos uma vez; em restart/replay o mesmo ponto pode
-- reaparecer. No startup limpamos a janela operacional recente, que é a usada
-- por telas e certificações. Deduplicação histórica pesada não deve travar a
-- inicialização porque chunks antigos podem estar comprimidos pelo TimescaleDB.
DELETE FROM process_readings a
USING process_readings b
WHERE a.ctid < b.ctid
  AND a.ts = b.ts
  AND a.device_id = b.device_id
  AND a.tag_id = b.tag_id
  AND a.ts > NOW() - INTERVAL '30 minutes'
  AND b.ts > NOW() - INTERVAL '30 minutes';

-- ─────────────────────────────────────────────────────────────────────────────
-- Compressão nativa (colunar) — ativa após 7 dias
-- compress_segmentby agrupa por device+tag dentro do chunk comprimido
-- ─────────────────────────────────────────────────────────────────────────────

ALTER TABLE process_readings SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'device_id, tag_id',
    timescaledb.compress_orderby   = 'ts DESC'
);

SELECT add_compression_policy(
    'process_readings',
    compress_after => INTERVAL '7 days',
    if_not_exists  => TRUE
);

-- ─────────────────────────────────────────────────────────────────────────────
-- Retenção — dados brutos mantidos por 365 dias (configurável)
-- ─────────────────────────────────────────────────────────────────────────────

SELECT add_retention_policy(
    'process_readings',
    drop_after    => INTERVAL '365 days',
    if_not_exists => TRUE
);

-- ─────────────────────────────────────────────────────────────────────────────
-- Continuous aggregates — materialized para queries de visualização rápidas
-- ─────────────────────────────────────────────────────────────────────────────

-- Granularidade 1 minuto (trends de curto prazo, dashboards operacionais)
CREATE MATERIALIZED VIEW IF NOT EXISTS readings_1min
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    time_bucket('1 minute', ts)     AS bucket,
    site_id, device_id, device_type, tag_id, unit,
    avg(value)::DOUBLE PRECISION    AS avg_val,
    min(value)::DOUBLE PRECISION    AS min_val,
    max(value)::DOUBLE PRECISION    AS max_val,
    last(value, ts)::DOUBLE PRECISION AS last_val,
    count(*)                        AS sample_count
FROM process_readings
WHERE quality != 'bad'
GROUP BY bucket, site_id, device_id, device_type, tag_id, unit
WITH NO DATA;

SELECT add_continuous_aggregate_policy('readings_1min',
    start_offset      => INTERVAL '3 minutes',
    end_offset        => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists     => TRUE
);

-- Granularidade 1 hora (tendências, relatórios, treinamento OPERA)
CREATE MATERIALIZED VIEW IF NOT EXISTS readings_1hour
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    time_bucket('1 hour', ts)       AS bucket,
    site_id, device_id, device_type, tag_id, unit,
    avg(value)::DOUBLE PRECISION    AS avg_val,
    min(value)::DOUBLE PRECISION    AS min_val,
    max(value)::DOUBLE PRECISION    AS max_val,
    last(value, ts)::DOUBLE PRECISION AS last_val,
    count(*)                        AS sample_count
FROM process_readings
WHERE quality != 'bad'
GROUP BY bucket, site_id, device_id, device_type, tag_id, unit
WITH NO DATA;

SELECT add_continuous_aggregate_policy('readings_1hour',
    start_offset      => INTERVAL '3 hours',
    end_offset        => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists     => TRUE
);

-- Granularidade 1 dia (relatórios mensais, análise de longo prazo)
CREATE MATERIALIZED VIEW IF NOT EXISTS readings_1day
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    time_bucket('1 day', ts)        AS bucket,
    site_id, device_id, device_type, tag_id, unit,
    avg(value)::DOUBLE PRECISION    AS avg_val,
    min(value)::DOUBLE PRECISION    AS min_val,
    max(value)::DOUBLE PRECISION    AS max_val,
    last(value, ts)::DOUBLE PRECISION AS last_val,
    count(*)                        AS sample_count
FROM process_readings
WHERE quality != 'bad'
GROUP BY bucket, site_id, device_id, device_type, tag_id, unit
WITH NO DATA;

SELECT add_continuous_aggregate_policy('readings_1day',
    start_offset      => INTERVAL '3 days',
    end_offset        => INTERVAL '1 day',
    schedule_interval => INTERVAL '1 hour',
    if_not_exists     => TRUE
);

-- Compressão dos aggregates
ALTER MATERIALIZED VIEW readings_1min  SET (timescaledb.compress = true);
ALTER MATERIALIZED VIEW readings_1hour SET (timescaledb.compress = true);
ALTER MATERIALIZED VIEW readings_1day  SET (timescaledb.compress = true);

SELECT add_compression_policy('readings_1min',  compress_after => INTERVAL '1 hour',  if_not_exists => TRUE);
SELECT add_compression_policy('readings_1hour', compress_after => INTERVAL '1 day',   if_not_exists => TRUE);
SELECT add_compression_policy('readings_1day',  compress_after => INTERVAL '7 days',  if_not_exists => TRUE);

-- ─────────────────────────────────────────────────────────────────────────────
-- Configuração de deadband por tag (gerenciada via API)
-- ─────────────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS tag_compression_config (
    device_id       TEXT    NOT NULL,
    tag_id          TEXT    NOT NULL,
    deadband        DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    sdt_deviation   DOUBLE PRECISION NOT NULL DEFAULT 0.5,
    enabled         BOOLEAN NOT NULL DEFAULT true,
    updated_at      TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (device_id, tag_id)
);
