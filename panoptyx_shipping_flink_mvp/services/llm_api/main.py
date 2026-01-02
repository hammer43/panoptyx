"""LLM API: lightweight interface for a chat-style UX over Panoptyx streams.

- Provides /chat endpoint that answers questions like:
    * "Why did product P123 raise price?"
    * "What changed in the last minute for P123?"
    * "Top 5 SKUs under pressure right now?"

- Uses a background Kafka consumer to keep an in-memory latest-state cache.
- Optionally calls Gemini on Vertex AI. If LLM is disabled, returns a templated answer.
"""

import json
import os
import time
import threading
from typing import Dict, Optional, Tuple, Any, List

import requests
from fastapi import FastAPI
from pydantic import BaseModel
from services.common.serde import make_feature_deserializer
from confluent_kafka import Consumer

try:
    import google.auth
    from google.auth.transport.requests import Request as GoogleAuthRequest
except Exception:
    google = None  # type: ignore


BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "")
API_KEY = os.getenv("KAFKA_API_KEY", "")
API_SECRET = os.getenv("KAFKA_API_SECRET", "")

FEATURES_TOPIC = os.getenv("TOPIC_FEATURES", "panoptyx.shipping.features_1m.v1")
PRED_TOPIC = os.getenv("TOPIC_PREDICTIONS", "panoptyx.shipping.predictions.v1")
ACTIONS_TOPIC = os.getenv("TOPIC_ACTIONS", "panoptyx.shipping.actions.v1")
EXPL_TOPIC = os.getenv("TOPIC_ACTION_EXPLANATIONS", "panoptyx.shipping.action_explanations.v1")

LLM_ENABLED = os.getenv("LLM_ENABLED", "false").lower() in ("1", "true", "yes", "y")
GCP_PROJECT = os.getenv("GCP_PROJECT_ID", "")
GCP_LOCATION = os.getenv("GCP_LOCATION", "us-central1")
GEMINI_MODEL = os.getenv("VERTEX_GEMINI_MODEL", "gemini-1.5-flash-002")


def _kafka_conf(group_id: str) -> Dict[str, str]:
    if not BOOTSTRAP or not API_KEY or not API_SECRET:
        raise RuntimeError("Missing Confluent Cloud config. Set KAFKA_BOOTSTRAP_SERVERS, KAFKA_API_KEY, KAFKA_API_SECRET.")
    return {
        "bootstrap.servers": BOOTSTRAP,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": API_KEY,
        "sasl.password": API_SECRET,
        "group.id": group_id,
        "auto.offset.reset": "latest",
    }


def _pk(product_id: str, region: str) -> str:
    return f"{product_id}|{region}"


class ChatRequest(BaseModel):
    query: str
    product_id: Optional[str] = None
    region: Optional[str] = None
    limit: int = 5


class ChatResponse(BaseModel):
    answer: str
    context: Dict[str, Any]


class Cache:
    def __init__(self) -> None:
        self.features: Dict[str, dict] = {}
        self.preds: Dict[str, dict] = {}
        self.latest_action_by_key: Dict[str, dict] = {}
        self.expl_by_action_id: Dict[str, str] = {}
        self.last_seen_ts_ms: int = int(time.time() * 1000)

    def snapshot(self, product_id: Optional[str], region: Optional[str]) -> Dict[str, Any]:
        if product_id and region:
            key = _pk(product_id, region)
            action = self.latest_action_by_key.get(key, {})
            return {
                "key": key,
                "features": self.features.get(key, {}),
                "prediction": self.preds.get(key, {}),
                "latest_action": action,
                "latest_action_explanation": self.expl_by_action_id.get(action.get("action_id", ""), ""),
            }
        return {
            "num_keys": len(self.features),
            "last_seen_ts_ms": self.last_seen_ts_ms,
        }


def _get_vertex_token() -> Optional[str]:
    if not google:
        return None
    try:
        creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
        creds.refresh(GoogleAuthRequest())
        return creds.token
    except Exception:
        return None


def _gemini_chat(prompt: str) -> str:
    if not LLM_ENABLED:
        return "LLM_DISABLED: " + prompt[:240].replace("\n", " ") + "..."

    token = _get_vertex_token()
    if not token or not GCP_PROJECT:
        return "LLM_FALLBACK: " + prompt[:240].replace("\n", " ") + "..."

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
            "maxOutputTokens": 512,
        }
    }
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    try:
        r = requests.post(url, headers=headers, data=json.dumps(payload), timeout=20)
        r.raise_for_status()
        data = r.json()
        candidates = data.get("candidates", [])
        if not candidates:
            return "LLM_EMPTY_RESPONSE"
        parts = candidates[0].get("content", {}).get("parts", [])
        if not parts:
            return "LLM_EMPTY_PARTS"
        return parts[0].get("text", "LLM_NO_TEXT")
    except Exception as e:
        return f"LLM_ERROR: {e}"


def _build_chat_prompt(q: str, ctx: Dict[str, Any]) -> str:
    return (
        "You are Panoptyx Chat, a real-time pricing copilot.\n"
        "Use ONLY the provided context. If missing, say what is missing.\n"
        "Be concise.\n\n"
        f"USER QUESTION: {q}\n\n"
        f"CONTEXT JSON: {json.dumps(ctx, ensure_ascii=False)}\n\n"
        "Answer with:\n"
        "1) a direct answer\n"
        "2) one next-step check (metric to watch)\n"
    )


def start_consumers(cache: Cache) -> None:
    c_feat = Consumer(_kafka_conf("panoptyx-llm-api-features"))
    c_pred = Consumer(_kafka_conf("panoptyx-llm-api-preds"))
    c_act = Consumer(_kafka_conf("panoptyx-llm-api-actions"))
    c_expl = Consumer(_kafka_conf("panoptyx-llm-api-explanations"))

    c_feat.subscribe([FEATURES_TOPIC])
    c_pred.subscribe([PRED_TOPIC])
    c_act.subscribe([ACTIONS_TOPIC])
    c_expl.subscribe([EXPL_TOPIC])

    def pump(consumer: Consumer, handler):
        while True:
            msg = consumer.poll(1.0)
            if not msg:
                continue
            if msg.error():
                continue
            try:
                val = feature_deser(msg.value(), TOPIC_FEATURES)
                handler(val)
                cache.last_seen_ts_ms = int(time.time() * 1000)
            except Exception:
                continue

    def handle_feat(val: dict):
        k = _pk(val.get("product_id", ""), val.get("region", ""))
        cache.features[k] = val

    def handle_pred(val: dict):
        k = _pk(val.get("product_id", ""), val.get("region", ""))
        cache.preds[k] = val

    def handle_act(val: dict):
        k = _pk(val.get("product_id", ""), val.get("region", ""))
        cache.latest_action_by_key[k] = val

    def handle_expl(val: dict):
        aid = val.get("action_id", "")
        txt = val.get("explanation", "")
        if aid and txt:
            cache.expl_by_action_id[aid] = txt

    threads = [
        threading.Thread(target=pump, args=(c_feat, handle_feat), daemon=True),
        threading.Thread(target=pump, args=(c_pred, handle_pred), daemon=True),
        threading.Thread(target=pump, args=(c_act, handle_act), daemon=True),
        threading.Thread(target=pump, args=(c_expl, handle_expl), daemon=True),
    ]
    for t in threads:
        t.start()


app = FastAPI(title="Panoptyx LLM Interface")

_cache = Cache()
_started = False


@app.on_event("startup")
def _on_startup():
    global _started
    if not _started:
        start_consumers(_cache)
        _started = True


@app.get("/health")
def health():
    return {"ok": True, "llm_enabled": LLM_ENABLED, "topics": {"features": FEATURES_TOPIC, "predictions": PRED_TOPIC, "actions": ACTIONS_TOPIC, "explanations": EXPL_TOPIC}}


@app.post("/chat", response_model=ChatResponse)
def chat(req: ChatRequest):
    ctx = _cache.snapshot(req.product_id, req.region)

    # Lightweight heuristics for "top pressure" without LLM
    if (not req.product_id or not req.region) and ("top" in req.query.lower() and "pressure" in req.query.lower()):
        # Extract pressure_proxy if present
        items = []
        for k, feat in _cache.features.items():
            p = feat.get("pressure_proxy")
            if p is not None:
                items.append((k, float(p)))
        items.sort(key=lambda x: x[1], reverse=True)
        top = items[: max(1, min(req.limit, 20))]
        ctx["top_pressure"] = [{"key": k, "pressure_proxy": v} for k, v in top]

    prompt = _build_chat_prompt(req.query, ctx)
    answer = _gemini_chat(prompt)
    return ChatResponse(answer=answer, context=ctx)