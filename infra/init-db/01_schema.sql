CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS postgis;

CREATE TABLE IF NOT EXISTS vessel_positions (
    time        TIMESTAMPTZ      NOT NULL,
    mmsi        INTEGER          NOT NULL,
    nav_status  SMALLINT,
    sog         REAL,
    cog         REAL,
    heading     SMALLINT,
    rot         SMALLINT,
    lon         DOUBLE PRECISION NOT NULL,
    lat         DOUBLE PRECISION NOT NULL,
    geom        GEOMETRY(Point, 4326),
    source      VARCHAR(16)      DEFAULT 'TERRESTRIAL'
    );

SELECT create_hypertable(
               'vessel_positions',
               by_range('time', INTERVAL '1 day'),
               if_not_exists => TRUE
       );

CREATE INDEX IF NOT EXISTS idx_vessel_positions_mmsi_time
    ON vessel_positions (mmsi, time DESC)
    INCLUDE (lon, lat, sog, cog, heading);

CREATE INDEX IF NOT EXISTS idx_vessel_positions_geom
    ON vessel_positions USING GIST (geom);

ALTER TABLE vessel_positions SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'mmsi',
    timescaledb.compress_orderby = 'time DESC'
    );
SELECT add_compression_policy('vessel_positions', INTERVAL '2 days', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS vessel_static (
    mmsi         INTEGER PRIMARY KEY,
    imo          INTEGER,
    call_sign    VARCHAR(16),
    ship_name    VARCHAR(32),
    ship_type    SMALLINT,
    dim_bow      SMALLINT,
    dim_stern    SMALLINT,
    dim_port     SMALLINT,
    dim_starboard SMALLINT,
    draught      REAL,
    destination  VARCHAR(32),
    updated_at   TIMESTAMPTZ DEFAULT NOW()
    );

CREATE TABLE IF NOT EXISTS maritime_alerts (
    alert_id     BIGSERIAL PRIMARY KEY,
    detected_at  TIMESTAMPTZ NOT NULL,
    alert_type   VARCHAR(24) NOT NULL, -- SPOOFING | GOING_DARK | STS_TRANSFER
    mmsi_primary INTEGER     NOT NULL,
    mmsi_partner INTEGER,
    lon          DOUBLE PRECISION,
    lat          DOUBLE PRECISION,
    details      JSONB
    );
CREATE INDEX IF NOT EXISTS idx_alerts_time ON maritime_alerts (detected_at DESC);