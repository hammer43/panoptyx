# Panoptyx Shipping (MVP)

A streaming **omniprediction** + **guardrailed decision** loop for shipping operations, built for Confluent Cloud + Google Cloud (Vertex AI optional).

## What you get

**Two prediction heads**
1) **Volume forecast** (multi-horizon) as quantiles: **P10 / P50 / P90**  
2) **SLA-miss probability** (capacity stockout): probability an order will miss its delivery SLA due to capacity / throughput constraints

**Closed loop**
Kafka topics → ksqlDB features → online predictor → actions back to Kafka → (optional) feedback.

---

## Topics (create in Confluent Cloud)

Recommended partitions: **6**  
Key: `lane_id|region`

Raw event topics:
- `panoptyx.shipping.orders.v1`
- `panoptyx.shipping.shipment_updates.v1`
- `panoptyx.shipping.carrier_capacity.v1`
- `panoptyx.shipping.fc_capacity.v1`
- `panoptyx.shipping.actions_applied.v1` (optional feedback)

Derived topics:
- `panoptyx.shipping.features_1m.v1`
- `panoptyx.shipping.predictions.v1`
- `panoptyx.shipping.actions.v1`
- `panoptyx.shipping.action_explanations.v1` (optional LLM sidecar)

---

## Quick start (local)

1) Python env
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# fill KAFKA_BOOTSTRAP_SERVERS / KAFKA_API_KEY / KAFKA_API_SECRET
```

2) Run the synthetic generator (produces raw events)
```bash
python -m generator.producer_shipping --scenario surge
```

3) In Confluent Cloud ksqlDB editor, run:
- `ksqldb/setup_shipping.sql`

Verify:
```sql
SELECT * FROM shipping_features_1m EMIT CHANGES;
```

4) Train LightGBM models (optional but recommended for “advanced ML”)
```bash
python -m ml.train_lgbm --days 7
```

5) Run the online predictor
```bash
python -m services.shipping_predictor.main
```

6) Optional: run LLM sidecar + chat API + UI
```bash
python -m services.llm_sidecar.main
uvicorn services.llm_api.main:app --host 0.0.0.0 --port 8081
cd ui && npm install && npm run dev
```

---

## Metrics (advanced ML)

- Volume quantiles: pinball loss + interval coverage
- SLA-miss probability: Brier score + ECE (Expected Calibration Error)



## Shipping: baselines + metrics

For a demoable comparison (Brier/ECE + regret vs baselines), see `docs/shipping_metrics.md`.


## API Gateway (for React UI)

Run the API gateway to expose a simple REST/WebSocket interface for the UI:

```bash
uvicorn services.api_gateway.main:app --host 0.0.0.0 --port 8080
```

Then:
- `GET /shipping/keys`
- `GET /shipping/state?key=L1|US-NY`
- `GET /shipping/metrics`

See `services/api_gateway/README.md` for details.
