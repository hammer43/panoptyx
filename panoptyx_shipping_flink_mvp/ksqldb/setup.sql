-- Panoptyx MVP ksqlDB setup (JSON + event_ts_ms epoch millis)

CREATE STREAM clicks_raw (
  event_id VARCHAR,
  event_ts_ms BIGINT,
  event_time VARCHAR,
  product_id VARCHAR,
  region VARCHAR,
  session_id VARCHAR,
  user_id_hash VARCHAR,
  price_seen DOUBLE,
  channel VARCHAR
) WITH (KAFKA_TOPIC='panoptyx.clicks.v1', VALUE_FORMAT='JSON', TIMESTAMP='event_ts_ms');

CREATE STREAM orders_raw (
  event_id VARCHAR,
  event_ts_ms BIGINT,
  event_time VARCHAR,
  product_id VARCHAR,
  region VARCHAR,
  order_id VARCHAR,
  qty INT,
  unit_price DOUBLE,
  currency VARCHAR
) WITH (KAFKA_TOPIC='panoptyx.orders.v1', VALUE_FORMAT='JSON', TIMESTAMP='event_ts_ms');

CREATE STREAM inventory_raw (
  event_id VARCHAR,
  event_ts_ms BIGINT,
  event_time VARCHAR,
  product_id VARCHAR,
  region VARCHAR,
  on_hand INT,
  reserved INT,
  inbound_qty INT,
  inbound_eta_minutes INT
) WITH (KAFKA_TOPIC='panoptyx.inventory.v1', VALUE_FORMAT='JSON', TIMESTAMP='event_ts_ms');

CREATE STREAM competitor_raw (
  event_id VARCHAR,
  event_ts_ms BIGINT,
  event_time VARCHAR,
  product_id VARCHAR,
  region VARCHAR,
  competitor VARCHAR,
  competitor_price DOUBLE,
  currency VARCHAR
) WITH (KAFKA_TOPIC='panoptyx.competitor_prices.v1', VALUE_FORMAT='JSON', TIMESTAMP='event_ts_ms');

-- Re-key defensively
CREATE STREAM clicks_by_pk WITH (PARTITIONS=6) AS
  SELECT CONCAT(product_id,'|',region) AS pk, *
  FROM clicks_raw
  PARTITION BY CONCAT(product_id,'|',region);

CREATE STREAM orders_by_pk WITH (PARTITIONS=6) AS
  SELECT CONCAT(product_id,'|',region) AS pk, *
  FROM orders_raw
  PARTITION BY CONCAT(product_id,'|',region);

CREATE STREAM inventory_by_pk WITH (PARTITIONS=6) AS
  SELECT CONCAT(product_id,'|',region) AS pk, *
  FROM inventory_raw
  PARTITION BY CONCAT(product_id,'|',region);

CREATE STREAM competitor_by_pk WITH (PARTITIONS=6) AS
  SELECT CONCAT(product_id,'|',region) AS pk, *
  FROM competitor_raw
  PARTITION BY CONCAT(product_id,'|',region);

-- Latest state
CREATE TABLE inventory_latest AS
  SELECT pk,
         LATEST_BY_OFFSET(on_hand) AS on_hand,
         LATEST_BY_OFFSET(reserved) AS reserved,
         LATEST_BY_OFFSET(inbound_qty) AS inbound_qty,
         LATEST_BY_OFFSET(inbound_eta_minutes) AS inbound_eta_minutes
  FROM inventory_by_pk
  GROUP BY pk;

CREATE TABLE competitor_latest AS
  SELECT pk,
         LATEST_BY_OFFSET(competitor_price) AS competitor_price
  FROM competitor_by_pk
  GROUP BY pk;

-- Windowed counts (1 minute)
CREATE TABLE clicks_1m AS
  SELECT pk,
         WINDOWSTART AS window_start,
         WINDOWEND AS window_end,
         COUNT(*) AS clicks_1m
  FROM clicks_by_pk
  WINDOW TUMBLING (SIZE 1 MINUTE)
  GROUP BY pk;

CREATE TABLE orders_1m AS
  SELECT pk,
         WINDOWSTART AS window_start,
         WINDOWEND AS window_end,
         COUNT(*) AS orders_1m
  FROM orders_by_pk
  WINDOW TUMBLING (SIZE 1 MINUTE)
  GROUP BY pk;

-- Assemble features stream
CREATE STREAM features_1m WITH (KAFKA_TOPIC='panoptyx.features_1m.v1', VALUE_FORMAT='JSON', PARTITIONS=6) AS
  SELECT c.pk AS pk,
         c.window_start AS window_start,
         c.window_end AS window_end,
         c.clicks_1m AS clicks_1m,
         COALESCE(o.orders_1m, 0) AS orders_1m,
         CASE WHEN c.clicks_1m = 0 THEN 0.0 ELSE (CAST(COALESCE(o.orders_1m,0) AS DOUBLE) / CAST(c.clicks_1m AS DOUBLE)) END AS conversion_1m,
         il.on_hand AS on_hand,
         il.inbound_eta_minutes AS inbound_eta_minutes,
         cl.competitor_price AS competitor_price,
         CASE WHEN il.on_hand IS NULL OR il.on_hand <= 0 THEN 999.0 ELSE (CAST(COALESCE(o.orders_1m,0) AS DOUBLE) / CAST(il.on_hand AS DOUBLE)) END AS pressure_proxy
  FROM clicks_1m c
  LEFT JOIN orders_1m o
    ON c.pk = o.pk AND c.window_start = o.window_start
  LEFT JOIN inventory_latest il
    ON c.pk = il.pk
  LEFT JOIN competitor_latest cl
    ON c.pk = cl.pk
  EMIT CHANGES;
