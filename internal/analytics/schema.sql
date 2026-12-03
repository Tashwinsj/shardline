CREATE TABLE IF NOT EXISTS access_log (
    id BIGSERIAL PRIMARY KEY,
    ts TIMESTAMPTZ NOT NULL DEFAULT now(),
    key TEXT NOT NULL,
    op TEXT NOT NULL,
    bytes BIGINT NOT NULL,
    latency_ms DOUBLE PRECISION NOT NULL,
    node TEXT NOT NULL,
    status TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS access_log_key_idx ON access_log (key);
