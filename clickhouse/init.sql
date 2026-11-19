-- Almacén de AeroRadar. Cada dato que se consulta tiene su propia columna tipada: ClickHouse solo
-- lee las columnas que pide la consulta y las agregaciones se hacen en SQL.
--
-- ReplacingMergeTree deduplica las reentregas de la proyección, que es at-least-once: deja una
-- fila por cada valor del ORDER BY, la de received_at mayor. Solo deduplica dentro de una misma
-- partición, así que la partición sale de la clave (el día del evento) y nunca de received_at.
-- El TTL sí usa received_at: el replay es del 10-nov y con la hora del evento se borraría al llegar.
CREATE DATABASE IF NOT EXISTS aero;
CREATE USER IF NOT EXISTS radar IDENTIFIED BY 'local-radar-demo';

CREATE TABLE IF NOT EXISTS aero.positions (
  icao FixedString(6),
  callsign LowCardinality(Nullable(String)),
  event_time DateTime64(3, 'UTC'),
  latitude Float64,
  longitude Float64,
  altitude_m Nullable(Float32),
  velocity_mps Nullable(Float32),
  track_deg Nullable(Float32),
  vertical_rate_mps Nullable(Float32),
  measured_vertical_rate_mps Nullable(Float32),
  on_ground Nullable(Bool),
  squawk LowCardinality(Nullable(String)),
  airborne Bool,
  zone LowCardinality(String),
  nearest_airport LowCardinality(String),
  airport_distance_m Float32,
  height_above_airport_m Nullable(Float32),
  movement LowCardinality(String),
  segment_distance_m Float32,
  tracked_distance_m Float64,
  source LowCardinality(String),
  published_at DateTime64(3, 'UTC'),
  received_at DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(received_at)
PARTITION BY toDate(event_time)
ORDER BY (icao, event_time)
TTL toDateTime(received_at) + INTERVAL 7 DAY;

-- El id es un hash de (icao, tipo, instante), así que (event_time, id) deduplica igual que el id
-- solo y deja las señales ordenadas por tiempo para leer las últimas.
CREATE TABLE IF NOT EXISTS aero.alerts (
  id FixedString(24),
  type LowCardinality(String),
  icao FixedString(6),
  callsign LowCardinality(Nullable(String)),
  latitude Float64,
  longitude Float64,
  event_time DateTime64(3, 'UTC'),
  message LowCardinality(String),
  source LowCardinality(String),
  published_at DateTime64(3, 'UTC'),
  received_at DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(received_at)
PARTITION BY toDate(event_time)
ORDER BY (event_time, id)
TTL toDateTime(received_at) + INTERVAL 7 DAY;

-- Una fila por minuto y zona, tal como la cierra Flink. Los movimientos van en mapas
-- aeropuerto -> número, que se suman en SQL para la tabla de aeropuertos.
CREATE TABLE IF NOT EXISTS aero.windows (
  minute DateTime('UTC'),
  zone LowCardinality(String),
  airborne_aircraft UInt32,
  position_count UInt32,
  landings_observed Map(LowCardinality(String), UInt32),
  takeoffs_observed Map(LowCardinality(String), UInt32),
  published_at DateTime64(3, 'UTC'),
  received_at DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(received_at)
PARTITION BY toDate(minute)
ORDER BY (minute, zone)
TTL toDateTime(received_at) + INTERVAL 7 DAY;

GRANT SELECT, INSERT ON aero.* TO radar;
