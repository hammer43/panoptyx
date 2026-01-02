-- Panoptyx Shipping — Flink SQL setup (Confluent Cloud)
-- Assumes these topics already exist AND have schemas registered (see ./schemas):
--   - panoptyx.shipping.orders.v1
--   - panoptyx.shipping.shipment_updates.v1
--
-- In Confluent Cloud, once schemas exist, Flink will expose these topics as *inferred tables*.
-- If your table names differ, use: SHOW TABLES; and SHOW CREATE TABLE <name>;

-- 1) Create the FEATURES sink table (this creates the topic panoptyx.shipping.features_1m.v1)
--    Default is AVRO + Schema Registry (good for Flink + governance).
CREATE TABLE `panoptyx.shipping.features_1m.v1` (
  `lane_id` STRING,
  `region` STRING,
  `window_end` TIMESTAMP_LTZ(3),
  `orders_1m` BIGINT,
  `units_1m` BIGINT,
  `carrier_capacity_1h` DOUBLE,
  `eta_late_rate_1m` DOUBLE,
  `pressure_proxy` DOUBLE
);

-- 2) Populate features every minute (tumbling window) keyed by lane_id + region.
--    Uses the $rowtime system column (default watermark strategy applies).
INSERT INTO `panoptyx.shipping.features_1m.v1`
SELECT
  o.lane_id,
  o.region,
  o.window_end,
  o.orders_1m,
  o.units_1m,
  1500.0 AS carrier_capacity_1h,
  COALESCE(s.eta_late_rate_1m, 0.0) AS eta_late_rate_1m,
  (CAST(o.units_1m AS DOUBLE) / 1500.0) * (1.0 + 5.0 * COALESCE(s.eta_late_rate_1m, 0.0)) AS pressure_proxy
FROM (
  SELECT
    lane_id,
    region,
    window_start,
    window_end,
    COUNT(*) AS orders_1m,
    SUM(units) AS units_1m
  FROM TABLE(
    TUMBLE(TABLE `panoptyx.shipping.orders.v1`, DESCRIPTOR($rowtime), INTERVAL '1' MINUTE)
  )
  GROUP BY lane_id, region, window_start, window_end
) o
LEFT JOIN (
  SELECT
    lane_id,
    region,
    window_start,
    window_end,
    AVG(CASE WHEN eta_ts_ms > sla_deadline_ts_ms THEN 1.0 ELSE 0.0 END) AS eta_late_rate_1m
  FROM TABLE(
    TUMBLE(TABLE `panoptyx.shipping.shipment_updates.v1`, DESCRIPTOR($rowtime), INTERVAL '1' MINUTE)
  )
  GROUP BY lane_id, region, window_start, window_end
) s
ON o.lane_id = s.lane_id AND o.region = s.region AND o.window_end = s.window_end;
