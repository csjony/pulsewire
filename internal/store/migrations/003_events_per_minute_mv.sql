CREATE MATERIALIZED VIEW IF NOT EXISTS events_per_minute_mv TO events_per_minute AS
SELECT
    tenant_id,
    type,
    toStartOfMinute(occurred_at) AS minute,
    uniqExactState(event_id) AS ids
FROM events
GROUP BY tenant_id, type, minute;
