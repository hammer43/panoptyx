# Panoptyx Shipping — Flink (Confluent Cloud)

This folder lets you run the **feature engineering** stage in **Confluent Cloud for Apache Flink** (instead of ksqlDB).

## What this does
- Reads raw JSON events from:
  - `panoptyx.shipping.orders.v1`
  - `panoptyx.shipping.shipment_updates.v1`
- Writes a 1-minute feature snapshot stream to:
  - `panoptyx.shipping.features_1m.v1` (created by Flink; default Avro+Schema Registry)

Those features are consumed by:
- `services/shipping_predictor`
- `services/shipping_baselines`
- `services/shipping_evaluator`
- `services/api_gateway` (for UI)

## Confluent Cloud (Console) steps
1. Create (or pick) an **Environment** + **Kafka Cluster**
2. Create a **Flink Compute Pool** and then a **Flink SQL Workspace**
3. Run the shipping generator locally to create & populate topics:
   - `python -m generator.producer_shipping --scenario baseline`
4. In **Schema Registry**, register schemas for the two source topics using files in `./schemas/`
   - Confluent Cloud will then expose them as *inferred tables* in Flink SQL
5. In your Flink SQL Workspace, paste and run `setup.sql`
6. Start the Python services (predictor/baselines/evaluator/api_gateway) using `.env`

## Notes
- The generator currently emits only orders + shipment updates. Capacity-related features are proxied via `pressure_proxy`.
- If you later add real carrier rate/capacity topics, extend `setup.sql` with additional joins.
