-- Un uplink por fila: crudo + decodificado (si la trama es válida).
CREATE TABLE uplinks (
  id          BIGSERIAL PRIMARY KEY,
  ts          TIMESTAMPTZ NOT NULL DEFAULT now(),   -- hora de llegada al ingestor
  device_id   TEXT NOT NULL,
  f_cnt       BIGINT,
  f_port      SMALLINT,
  payload_hex TEXT NOT NULL,
  rssi        REAL,
  snr         REAL,
  dr          SMALLINT,
  frecuencia  BIGINT,
  temperatura REAL,      -- °C
  humedad     REAL,      -- %HR
  presion     REAL,      -- hPa
  pm1_0       INTEGER,   -- µg/m³
  pm2_5       INTEGER,
  pm10        INTEGER,
  error       TEXT       -- motivo si no se pudo decodificar
);
CREATE INDEX idx_uplinks_ts ON uplinks (ts DESC);
