# Panoptyx Shipping API Gateway

This service aggregates the latest Kafka topic values into a single JSON response for a React UI.

## Run locally

```bash
export KAFKA_BOOTSTRAP_SERVERS=...
export KAFKA_API_KEY=...
export KAFKA_API_SECRET=...

uvicorn services.api_gateway.main:app --host 0.0.0.0 --port 8080
```

## Endpoints

- `GET /health`
- `GET /shipping/keys`
- `GET /shipping/state?key=L1|US-NY`
- `GET /shipping/state/{lane_id}/{region}`
- `GET /shipping/metrics`
- `WS  /ws?key=L1|US-NY`  (send any text as a ping; server replies with updated snapshots)

## UI flow

1. Poll `/shipping/keys` and show lanes.
2. For a selected lane, poll `/shipping/state` every 1-2s **or** open the WebSocket.
3. Render the two heads:
   - `prediction.sla_miss_prob_1h`
   - `prediction.volume_next_60_q*`
   plus model action and baseline actions.
