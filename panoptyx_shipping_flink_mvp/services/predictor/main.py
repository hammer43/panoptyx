from __future__ import annotations
import os, json, time, hashlib
from typing import List
from dotenv import load_dotenv
from confluent_kafka import Consumer, Producer

from generator.protocol import PredictionEvent, ActionEvent

def now_ms() -> int:
    return int(time.time()*1000)

def make_action_id(product_id: str, region: str, window_end: int, model_version: str, action: str, pct: float) -> str:
    s = f"{product_id}|{region}|{window_end}|{model_version}|{action}|{pct:.4f}"
    return hashlib.sha256(s.encode("utf-8")).hexdigest()

def produce_json(p: Producer, topic: str, key: str, payload: dict) -> None:
    p.produce(topic=topic, key=key.encode("utf-8"), value=json.dumps(payload).encode("utf-8"))
    p.poll(0)

def stub_predict(features: dict) -> PredictionEvent:
    pk = features.get("pk") or features.get("PK")
    product_id, region = pk.split("|", 1)
    # ksqlDB window_end is typically an integer epoch millis (depending on config)
    window_end = int(features.get("window_end", now_ms()))
    pressure = float(features.get("pressure_proxy", 0.0))
    orders_1m = float(features.get("orders_1m", 0.0))
    clicks_1m = float(features.get("clicks_1m", 0.0))

    demand_15m = max(0.0, orders_1m * 15.0)
    demand_1h  = max(0.0, orders_1m * 60.0)
    demand_1d  = max(0.0, orders_1m * 60.0 * 24.0)

    stockout = max(0.0, min(1.0, 0.1 + 2.5*pressure))
    confidence = max(0.2, min(0.95, 0.5 + 0.3*(clicks_1m/100.0)))

    return PredictionEvent(
        product_id=product_id,
        region=region,
        feature_window_end_ts_ms=window_end,
        event_ts_ms=now_ms(),
        demand_q15m=demand_15m,
        demand_q1h=demand_1h,
        demand_q1d=demand_1d,
        stockout_prob_24h=stockout,
        confidence=confidence,
        model_version="stub_v1",
    )

def policy(pred: PredictionEvent) -> ActionEvent:
    reason: List[str] = []
    guard: List[str] = []
    action = "HOLD"
    pct = 0.0

    if pred.confidence < 0.7:
        guard.append("CONFIDENCE_GATE_HOLD")
        reason.append("LOW_CONFIDENCE")
        return ActionEvent(
            action_id=make_action_id(pred.product_id, pred.region, pred.feature_window_end_ts_ms, pred.model_version, "HOLD", 0.0),
            product_id=pred.product_id, region=pred.region,
            feature_window_end_ts_ms=pred.feature_window_end_ts_ms,
            event_ts_ms=now_ms(),
            action="HOLD", pct_change=0.0, confidence=pred.confidence,
            reason_codes=reason, guardrails_applied=guard, policy_version="pv1"
        )

    if pred.stockout_prob_24h >= 0.7:
        action, pct = "RAISE", 0.05
        reason.append("HIGH_STOCKOUT_RISK")
    elif pred.stockout_prob_24h <= 0.3:
        action, pct = "LOWER", -0.03
        reason.append("LOW_STOCKOUT_RISK")
    else:
        action, pct = "HOLD", 0.0
        reason.append("MID_RISK")

    if abs(pct) > 0.10:
        pct = 0.10 if pct > 0 else -0.10
        guard.append("MAX_PCT_CLAMPED")

    return ActionEvent(
        action_id=make_action_id(pred.product_id, pred.region, pred.feature_window_end_ts_ms, pred.model_version, action, pct),
        product_id=pred.product_id, region=pred.region,
        feature_window_end_ts_ms=pred.feature_window_end_ts_ms,
        event_ts_ms=now_ms(),
        action=action, pct_change=pct, confidence=pred.confidence,
        reason_codes=reason, guardrails_applied=guard, policy_version="pv1"
    )

def main():
    load_dotenv()
    features_topic = os.environ["TOPIC_FEATURES"]
    predictions_topic = os.environ["TOPIC_PREDICTIONS"]
    actions_topic = os.environ["TOPIC_ACTIONS"]

    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL","SASL_SSL"),
        "sasl.mechanisms": os.getenv("KAFKA_SASL_MECHANISMS","PLAIN"),
        "sasl.username": os.environ["KAFKA_API_KEY"],
        "sasl.password": os.environ["KAFKA_API_SECRET"],
        "group.id": "panoptyx-predictor",
        "auto.offset.reset": "latest",
    })

    producer = Producer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL","SASL_SSL"),
        "sasl.mechanisms": os.getenv("KAFKA_SASL_MECHANISMS","PLAIN"),
        "sasl.username": os.environ["KAFKA_API_KEY"],
        "sasl.password": os.environ["KAFKA_API_SECRET"],
        "enable.idempotence": True,
        "acks": "all",
    })

    consumer.subscribe([features_topic])
    print(f"Predictor stub listening on {features_topic}")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print("ERROR:", msg.error())
                continue
            key = msg.key().decode("utf-8") if msg.key() else ""
            features = json.loads(msg.value().decode("utf-8"))
            features.setdefault("pk", features.get("PK", "") or key)

            pred = stub_predict(features)
            act = policy(pred)

            produce_json(producer, predictions_topic, key, pred.model_dump())
            produce_json(producer, actions_topic, key, act.model_dump())
            producer.flush(0)

            print(f"{key} -> {act.action} {act.pct_change:+.2f} (conf={act.confidence:.2f}, stockout={pred.stockout_prob_24h:.2f})")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        producer.flush(10)

if __name__ == "__main__":
    main()
