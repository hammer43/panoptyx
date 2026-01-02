"""LLM Sidecar: consumes Panoptyx streams and produces human-readable explanations.

- Consumes:
    * panoptyx.shipping.features_1m.v1
    * panoptyx.shipping.predictions.v1
    * panoptyx.shipping.actions.v1
- Produces:
    * panoptyx.shipping.action_explanations.v1

Design:
  * Does NOT sit on the critical action path.
  * If LLM is disabled (LLM_ENABLED=false), emits template explanations.
"""

import json
import os
import time
import threading
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

import requests
from services.common.serde import make_feature_deserializer
from confluent_kafka import Consumer, Producer

try:
    import google.auth
    from google.auth.transport.requests import Request as GoogleAuthRequest
except Exception:
    google = None  # type: ignore


FEATURES_TOPIC = os.getenv("TOPIC_FEATURES", "panoptyx.shipping.features_1m.v1")
PRED_TOPIC = os.getenv("TOPIC_PREDICTIONS", "panoptyx.shipping.predictions.v1")
ACTIONS_TOPIC = os.getenv("TOPIC_ACTIONS", "panoptyx.shipping.actions.v1")
OUT_TOPIC = os.getenv("TOPIC_ACTION_EXPLANATIONS", "panoptyx.shipping.action_explanations.v1")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "")
API_KEY = os.getenv("KAFKA_API_KEY", "")
API_SECRET = os.getenv("KAFKA_API_SECRET", "")

LLM_ENABLED = os.getenv("LLM_ENABLED", "false").lower() in ("1", "true", "yes", "y")

GCP_PROJECT = os.getenv("GCP_PROJECT_ID", "")
GCP_LOCATION = os.getenv("GCP_LOCATION", "us-central1")
GEMINI_MODEL = os.getenv("VERTEX_GEMINI_MODEL", "gemini-1.5-flash-002")


def _kafka_common_conf() -> Dict[str, str]:
    if not BOOTSTRAP or not API_KEY or not API_SECRET:
        raise RuntimeError("Missing Confluent Cloud config. Set KAFKA_BOOTSTRAP_SERVERS, KAFKA_API_KEY, KAFKA_API_SECRET.")
    return {
        "bootstrap.servers": BOOTSTRAP,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": API_KEY,
        "sasl.password": API_SECRET,
    }


def _producer() -> Producer:
    conf = _kafka_common_conf()
    # Safe defaults for demos
    conf.update({
        "linger.ms": 5,
        "acks": "all",
        "enable.idempotence": True,
    })
    return Producer(conf)


def _consumer(group_id: str) -> Consumer:
    conf = _kafka_common_conf()
    conf.update({
        "group.id": group_id,
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })
    return Consumer(conf)


def _pk(product_id: str, region: str) -> str:
    return f"{product_id}|{region}"


def _sha256(s: str) -> str:
    import hashlib
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def _action_key(action: dict) -> str:
    # deterministic id; must match your policy service if you already compute action_id there
    action_id = action.get("action_id")
    if action_id:
        return action_id
    content = "|".join([
        str(action.get("product_id", "")),
        str(action.get("region", "")),
        str(action.get("window_end", "")),
        str(action.get("policy_version", "")),
        str(action.get("action", "")),
        str(action.get("pct_change", "")),
    ])
    return _sha256(content)


def _get_vertex_token() -> Optional[str]:
    if not google:
        return None
    try:
        creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
        creds.refresh(GoogleAuthRequest())
        return creds.token
    except Exception:
        return None


def _gemini_explain(prompt: str) -> str:
    # Template mode for MVP without creds
    if not LLM_ENABLED:
        return "LLM_DISABLED: " + prompt[:180].replace("\n", " ") + "..."

    token = _get_vertex_token()
    if not token or not GCP_PROJECT:
        return "LLM_FALLBACK: " + prompt[:180].replace("\n", " ") + "..."

    url = (
        f"https://{GCP_LOCATION}-aiplatform.googleapis.com/v1/"
        f"projects/{GCP_PROJECT}/locations/{GCP_LOCATION}/publishers/google/models/{GEMINI_MODEL}:generateContent"
    )
    payload = {
        "contents": [{
            "role": "user",
            "parts": [{"text": prompt}]
        }],
        "generationConfig": {
            "temperature": 0.2,
            "maxOutputTokens": 256,
        }
    }
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    try:
        r = requests.post(url, headers=headers, data=json.dumps(payload), timeout=20)
        r.raise_for_status()
        data = r.json()
        # Best-effort parse
        candidates = data.get("candidates", [])
        if not candidates:
            return "LLM_EMPTY_RESPONSE"
        parts = candidates[0].get("content", {}).get("parts", [])
        if not parts:
            return "LLM_EMPTY_PARTS"
        return parts[0].get("text", "LLM_NO_TEXT")
    except Exception as e:
        return f"LLM_ERROR: {e}"


@dataclass
class State:
    features: Dict[str, dict]
    preds: Dict[str, dict]
    actions: Dict[str, dict]


def _build_prompt(action: dict, pred: Optional[dict], feat: Optional[dict]) -> str:
    # Keep it constrained to reduce hallucination.
    return (
        "You are Panoptyx, a guardrailed real-time pricing copilot.\n"
        "Write a concise explanation for the last price action in 1 headline + 3 bullets + 1 risk + 1 'watch next'.\n\n"
        f"ACTION: {json.dumps(action, ensure_ascii=False)}\n"
        f"PREDICTION: {json.dumps(pred or {}, ensure_ascii=False)}\n"
        f"FEATURES: {json.dumps(feat or {}, ensure_ascii=False)}\n\n"
        "Output format:\n"
        "Headline: ...\n"
        "- Bullet 1\n"
        "- Bullet 2\n"
        "- Bullet 3\n"
        "Risk: ...\n"
        "Watch next: ...\n"
    )


def main() -> None:
    prod = _producer()

    state = State(features={}, preds={}, actions={})

    # Consumers run in background; store latest per key/action_id
    c_feat = _consumer("panoptyx-llm-sidecar-features")
    c_pred = _consumer("panoptyx-llm-sidecar-preds")
    c_act = _consumer("panoptyx-llm-sidecar-actions")

    c_feat.subscribe([FEATURES_TOPIC])
    c_pred.subscribe([PRED_TOPIC])
    c_act.subscribe([ACTIONS_TOPIC])

    def pump_features():
        while True:
            msg = c_feat.poll(1.0)
            if not msg:
                continue
            if msg.error():
                continue
            try:
                val = feature_deser(msg.value(), TOPIC_FEATURES)
                k = _pk(val.get("product_id", ""), val.get("region", ""))
                state.features[k] = val
            except Exception:
                continue

    def pump_preds():
        while True:
            msg = c_pred.poll(1.0)
            if not msg:
                continue
            if msg.error():
                continue
            try:
                val = feature_deser(msg.value(), TOPIC_FEATURES)
                k = _pk(val.get("product_id", ""), val.get("region", ""))
                state.preds[k] = val
            except Exception:
                continue

    def pump_actions():
        while True:
            msg = c_act.poll(1.0)
            if not msg:
                continue
            if msg.error():
                continue
            try:
                action = feature_deser(msg.value(), TOPIC_FEATURES)
                k = _pk(action.get("product_id", ""), action.get("region", ""))
                aid = _action_key(action)
                state.actions[aid] = action

                prompt = _build_prompt(action, state.preds.get(k), state.features.get(k))
                explanation_text = _gemini_explain(prompt)

                out = {
                    "event_ts_ms": int(time.time() * 1000),
                    "action_id": aid,
                    "product_id": action.get("product_id"),
                    "region": action.get("region"),
                    "explanation": explanation_text,
                }
                prod.produce(OUT_TOPIC, key=k.encode("utf-8"), value=json.dumps(out).encode("utf-8"))
                prod.poll(0)
            except Exception:
                continue

    threads = [
        threading.Thread(target=pump_features, daemon=True),
        threading.Thread(target=pump_preds, daemon=True),
        threading.Thread(target=pump_actions, daemon=True),
    ]
    for t in threads:
        t.start()

    print(f"LLM sidecar running. Writing explanations to {OUT_TOPIC}. LLM_ENABLED={LLM_ENABLED}")
    try:
        while True:
            prod.flush(0)
            time.sleep(1.0)
    except KeyboardInterrupt:
        pass
    finally:
        try:
            c_feat.close()
            c_pred.close()
            c_act.close()
        except Exception:
            pass
        prod.flush(10)


if __name__ == "__main__":
    main()