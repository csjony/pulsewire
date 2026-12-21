CREATE TABLE IF NOT EXISTS events_per_minute
(
    tenant_id LowCardinality(String),
    type      LowCardinality(String),
    minute    DateTime('UTC'),
    ids       AggregateFunction(uniqExact, String)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (tenant_id, type, minute)
TTL minute + INTERVAL 400 DAY;
