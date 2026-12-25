-- Runs once, when the ClickHouse data directory is first created (docker-entrypoint-initdb.d).
--
-- raw      Kafka engine tables, materialized views, and the landing tables they write.
--          Written only by the materialized views; dbt reads it and never writes to it.
-- staging  dbt views: the current state of each table.
-- marts    dbt tables for analysis.

CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS marts;

-- Orders --------------------------------------------------------------------------------

-- Read each message as one raw JSON string. A message that does not match the expected shape
-- is skipped by the view's WHERE clause instead of stalling the consumer.
CREATE TABLE raw.kafka_orders
(
    payload String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list       = 'redpanda:9092',
    kafka_topic_list        = 'cdc.app.orders',
    kafka_group_name        = 'ch_orders_v1',
    kafka_format            = 'JSONAsString',
    kafka_num_consumers     = 1,
    kafka_handle_error_mode = 'stream',
    kafka_flush_interval_ms = 1000;

-- The latest version of each order wins by the source's log position (_version is the
-- PostgreSQL LSN), not by arrival time. _is_deleted marks deletes, which FINAL then hides.
CREATE TABLE raw.orders
(
    order_id        UInt64,
    customer_id     UInt64,
    status          LowCardinality(String),
    amount          Decimal(12, 2),
    src_updated_at  DateTime64(6, 'UTC'),
    _op             LowCardinality(String),
    _version        UInt64,
    _is_deleted     UInt8,
    _source_ts      DateTime64(3, 'UTC'),
    _synced_at      DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_version, _is_deleted)
ORDER BY order_id;

-- A delete arrives as a row with only the key filled in and __deleted = 'true'.
-- amount is money, so it stays exact all the way: numeric(12,2) in the source, text on the
-- wire (decimal.handling.mode = string), Decimal(12, 2) here. An amount that cannot be read
-- becomes 0, and make check reports it, because it compares every order's amount.
CREATE MATERIALIZED VIEW raw.mv_orders TO raw.orders AS
SELECT
    JSONExtractUInt(payload, 'order_id')                                              AS order_id,
    JSONExtractUInt(payload, 'customer_id')                                           AS customer_id,
    JSONExtractString(payload, 'status')                                              AS status,
    toDecimal64OrZero(JSONExtractString(payload, 'amount'), 2)                        AS amount,
    parseDateTime64BestEffortOrZero(JSONExtractString(payload, 'updated_at'), 6, 'UTC') AS src_updated_at,
    JSONExtractString(payload, '__op')                                                AS _op,
    JSONExtractUInt(payload, '__lsn')                                                 AS _version,
    JSONExtractString(payload, '__deleted') = 'true'                                  AS _is_deleted,
    fromUnixTimestamp64Milli(JSONExtractInt(payload, '__source_ts_ms'), 'UTC')        AS _source_ts,
    now64(3)                                                                          AS _synced_at
FROM raw.kafka_orders
WHERE JSONHas(payload, 'order_id');

-- Heartbeat -----------------------------------------------------------------------------

CREATE TABLE raw.kafka_heartbeat
(
    payload String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list       = 'redpanda:9092',
    kafka_topic_list        = 'cdc.app.cdc_heartbeat',
    kafka_group_name        = 'ch_heartbeat_v1',
    kafka_format            = 'JSONAsString',
    kafka_num_consumers     = 1,
    kafka_handle_error_mode = 'stream',
    kafka_flush_interval_ms = 1000;

CREATE TABLE raw.cdc_heartbeat
(
    id          UInt8,
    beat_at     DateTime64(6, 'UTC'),
    beat_count  UInt64,
    _version    UInt64,
    _synced_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_version)
ORDER BY id;

CREATE MATERIALIZED VIEW raw.mv_heartbeat TO raw.cdc_heartbeat AS
SELECT
    toUInt8(JSONExtractUInt(payload, 'id'))                                           AS id,
    parseDateTime64BestEffortOrZero(JSONExtractString(payload, 'beat_at'), 6, 'UTC')  AS beat_at,
    JSONExtractUInt(payload, 'beat_count')                                            AS beat_count,
    JSONExtractUInt(payload, '__lsn')                                                 AS _version,
    now64(3)                                                                          AS _synced_at
FROM raw.kafka_heartbeat
WHERE JSONHas(payload, 'id');
