-- Panoptyx Shipping: ksqlDB feature factory (1-minute cadence)

CREATE STREAM orders_raw (
  event_ts_ms BIGINT,
  event_time VARCHAR,
  order_id VARCHAR,
  lane_id VARCHAR,
  region VARCHAR,
  fc_id VARCHAR,
  carrier VARCHAR,
  units INTEGER,
  sla_deadline_ts_ms BIGINT
) WITH (
  KAFKA_TOPIC='panoptyx.shipping.orders.v1',
  VALUE_FORMAT='JSON',
  TIMESTAMP='event_ts_ms'
);

CREATE STREAM ship_raw (
  event_ts_ms BIGINT,
  event_time VARCHAR,
  shipment_id VARCHAR,
  order_id VARCHAR,
  lane_id VARCHAR,
  region VARCHAR,
  status VARCHAR,
  eta_ts_ms BIGINT,
  actual_delivery_ts_ms BIGINT,
  sla_deadline_ts_ms BIGINT
) WITH (
  KAFKA_TOPIC='panoptyx.shipping.shipment_updates.v1',
  VALUE_FORMAT='JSON',
  TIMESTAMP='event_ts_ms'
);

CREATE STREAM carrier_cap_raw (
  event_ts_ms BIGINT,
  event_time VARCHAR,
  lane_id VARCHAR,
  region VARCHAR,
  available_capacity_1h INTEGER
) WITH (
  KAFKA_TOPIC='panoptyx.shipping.carrier_capacity.v1',
  VALUE_FORMAT='JSON',
  TIMESTAMP='event_ts_ms'
);

-- Re-key by lane_id|region for co-partitioned joins
CREATE STREAM orders_by_lane AS
  SELECT
    CONCAT(lane_id, '|', region) AS pk,
    event_ts_ms, order_id, lane_id, region, fc_id, carrier, units, sla_deadline_ts_ms
  FROM orders_raw
  PARTITION BY CONCAT(lane_id, '|', region);

CREATE STREAM ship_by_lane AS
  SELECT
    CONCAT(lane_id, '|', region) AS pk,
    event_ts_ms, shipment_id, order_id, lane_id, region, status, eta_ts_ms, actual_delivery_ts_ms, sla_deadline_ts_ms
  FROM ship_raw
  PARTITION BY CONCAT(lane_id, '|', region);

CREATE STREAM carrier_cap_by_lane AS
  SELECT
    CONCAT(lane_id, '|', region) AS pk,
    event_ts_ms, lane_id, region, available_capacity_1h
  FROM carrier_cap_raw
  PARTITION BY CONCAT(lane_id, '|', region);

-- Latest capacity state per lane
CREATE TABLE carrier_cap_latest AS
  SELECT pk,
         LATEST_BY_OFFSET(available_capacity_1h) AS available_capacity_1h
  FROM carrier_cap_by_lane
  GROUP BY pk;

-- 1-minute order volume (units)
CREATE TABLE orders_1m AS
  SELECT pk,
         WINDOWSTART AS window_start,
         WINDOWEND AS window_end,
         SUM(units) AS units_1m,
         COUNT(*) AS orders_1m
  FROM orders_by_lane
  WINDOW TUMBLING (SIZE 1 MINUTE)
  GROUP BY pk;

-- SLA risk proxy: shipments created with ETA after SLA deadline
CREATE TABLE sla_risk_1m AS
  SELECT pk,
         WINDOWSTART AS window_start,
         WINDOWEND AS window_end,
         AVG(CASE WHEN eta_ts_ms > sla_deadline_ts_ms THEN 1.0 ELSE 0.0 END) AS eta_late_rate_1m
  FROM ship_by_lane
  WINDOW TUMBLING (SIZE 1 MINUTE)
  GROUP BY pk;

-- Assemble features (join latest capacity + windowed aggregates)
CREATE STREAM shipping_features_1m WITH (
  KAFKA_TOPIC='panoptyx.shipping.features_1m.v1',
  VALUE_FORMAT='JSON',
  PARTITIONS=6
) AS
  SELECT
    o.pk AS pk,
    SPLIT(o.pk, '|')[1] AS region,
    SPLIT(o.pk, '|')[0] AS lane_id,
    o.window_start,
    o.window_end,
    o.units_1m,
    o.orders_1m,
    COALESCE(s.eta_late_rate_1m, 0.0) AS eta_late_rate_1m,
    COALESCE(c.available_capacity_1h, 0) AS carrier_capacity_1h,
    CASE
      WHEN COALESCE(c.available_capacity_1h, 0) <= 0 THEN 999.0
      ELSE (o.units_1m * 60.0) / COALESCE(c.available_capacity_1h, 1)
    END AS pressure_proxy
  FROM orders_1m o
  LEFT JOIN sla_risk_1m s ON o.pk = s.pk AND o.window_end = s.window_end
  LEFT JOIN carrier_cap_latest c ON o.pk = c.pk
  EMIT CHANGES;
