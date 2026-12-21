CREATE TABLE IF NOT EXISTS events
(
    event_id    String,
    tenant_id   LowCardinality(String),
    type        LowCardinality(String),
    occurred_at DateTime64(3, 'UTC'),
    received_at DateTime64(3, 'UTC'),
    attributes  Map(LowCardinality(String), String),
    payload     String CODEC(ZSTD(3))
)
ENGINE = ReplacingMergeTree(received_at)
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (tenant_id, type, occurred_at, event_id)
TTL toDateTime(occurred_at) + INTERVAL 400 DAY;
