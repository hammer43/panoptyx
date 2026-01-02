# services/api_gateway/state.py
"""
Kafka aggregation state for the Shipping API Gateway.

- Consumes:
  * TOPIC_FEATURES (Schema Registry / Flink-produced, decoded via services.common.serde.make_feature_deserializer)
  * TOPIC_PREDICTIONS, TOPIC_ACTIONS, TOPIC_BASELINES, TOPIC_EXPLANATIONS, TOPIC_METRICS (JSON)
- Keeps latest message per lane_id|region key
- Filters out junk keys like "test" and "None|None"
- Forces IPv4 + better DNS (WSL/Confluent stability)
- Uses unique consumer group IDs per run to avoid “committed at end” issues
- Provides llm_context(key) helper (does NOT call LLM; just assembles grounded JSON context)
"""

from __future__ import annotations

import json
import os
import threading
import time
from typing import Any, Dict, Optional, List, Callable, Tuple

from confluent_kafka import Consumer
from services.common.serde import make_feature_deserializer

# ---- Deserializer for Flink-produced features (Schema Registry / Avro/JSON-registry/etc) ----
feature_deser = make_feature_deserializer()


# ---- Kafka config ----
def _kafka_conf(group_id: str) -> Dict[str, Any]:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "")
    api_key = os.getenv("KAFKA_API_KEY", "")
    api_secret = os.getenv("KAFKA_API_SECRET", "")
    if not bootstrap or not api_key or not api_secret:
        raise RuntimeError(
            "Missing Confluent Cloud config. Set KAFKA_BOOTSTRAP_SERVERS, "
            "KAFKA_API_KEY, KAFKA_API_SECRET."
        )

    return {
        "bootstrap.servers": bootstrap,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": api_key,
        "sasl.password": api_secret,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
        # WSL stability
        "broker.address.family": "v4",
        "client.dns.lookup": "use_all_dns_ips",
    }


# ---- helpers ----
def _decode_json_value(msg) -> Optional[Dict[str, Any]]:
    val = msg.value()
    if not val:
        return None
    try:
        return json.loads(val.decode("utf-8"))
    except Exception:
        return None


def _is_bad_key(k: str) -> bool:
    if not k:
        return True
    if k in ("test", "None|None"):
        return True
    if "None" in k:
        return True
    return False


def _try_decode_msg_key(msg) -> str:
    try:
        mk = msg.key()
        if mk:
            s = mk.decode("utf-8")
            return "" if _is_bad_key(s) else s
    except Exception:
        pass
    return ""


def _split_lane_region(key: str) -> Tuple[Optional[str], Optional[str]]:
    if not key or "|" not in key:
        return None, None
    lane, region = key.split("|", 1)
    lane = lane.strip() or None
    region = region.strip() or None
    if lane == "None":
        lane = None
    if region == "None":
        region = None
    return lane, region


def _key_from_payload(payload: Dict[str, Any]) -> str:
    lane = payload.get("lane_id")
    region = payload.get("region")
    if lane is None or region is None:
        return ""
    k = f"{lane}|{region}"
    return "" if _is_bad_key(k) else k


def _choose_key_and_backfill(msg, payload: Dict[str, Any]) -> str:
    """
    1) Prefer Kafka message key (e.g., L1|US-NY) if sane.
    2) Else fallback to payload lane_id/region.
    Also backfills lane_id/region into payload if missing but msg.key provides them.
    """
    k = _try_decode_msg_key(msg)
    if k:
        lane, region = _split_lane_region(k)
        # backfill only if missing/null
        if payload.get("lane_id") in (None, "None") and lane:
            payload["lane_id"] = lane
        if payload.get("region") in (None, "None") and region:
            payload["region"] = region
        # keep payload key consistent (optional)
        if "key" not in payload:
            payload["key"] = k
        return k

    # fallback to payload lane/region
    k2 = _key_from_payload(payload)
    if k2 and "key" not in payload:
        payload["key"] = k2
    return k2


class ShippingState:
    """Keeps the latest message per key for each shipping topic. Key is lane_id|region."""

    def __init__(self):
        self._lock = threading.Lock()

        self._features: Dict[str, Dict[str, Any]] = {}
        self._pred: Dict[str, Dict[str, Any]] = {}
        self._action: Dict[str, Dict[str, Any]] = {}
        self._baselines: Dict[str, Dict[str, Dict[str, Any]]] = {}
        self._explain: Dict[str, Dict[str, Any]] = {}
        self._metrics: Optional[Dict[str, Any]] = None

        self._version: Dict[str, int] = {}
        self._threads: List[threading.Thread] = []
        self._running = False

        # Unique run-id so we don’t get “committed offsets at end” and read nothing
        self._run_id = str(int(time.time()))

    # ---- public API ----
    def start(self) -> None:
        if self._running:
            return
        self._running = True

        # Read topic envs at start-time (after `set -a; source .env; set +a`)
        topic_features = os.getenv("TOPIC_FEATURES", "panoptyx.shipping.features_1m_upsert.v1")
        topic_predictions = os.getenv("TOPIC_PREDICTIONS", "panoptyx.shipping.predictions.v1")
        topic_actions = os.getenv("TOPIC_ACTIONS", "panoptyx.shipping.actions.v1")

        topic_baselines = (
            os.getenv("TOPIC_BASELINES")
            or os.getenv("TOPIC_BASELINE_ACTIONS")
            or "panoptyx.shipping.baseline_actions.v1"
        )
        topic_explanations = (
            os.getenv("TOPIC_EXPLANATIONS")
            or os.getenv("TOPIC_ACTION_EXPLANATIONS")
            or "panoptyx.shipping.action_explanations.v1"
        )
        topic_metrics = os.getenv("TOPIC_METRICS", "panoptyx.shipping.metrics.v1")

        topics: List[tuple[str, Callable[[str, Any], None]]] = [
            (topic_features, self._on_features),
            (topic_predictions, self._on_pred),
            (topic_actions, self._on_action),
            (topic_baselines, self._on_baseline),
            (topic_explanations, self._on_explain),
            (topic_metrics, self._on_metrics),
        ]

        for topic, handler in topics:
            t = threading.Thread(target=self._consume_loop, args=(topic, handler), daemon=True)
            t.start()
            self._threads.append(t)

    def keys(self) -> List[str]:
        with self._lock:
            k = (
                set(self._features.keys())
                | set(self._pred.keys())
                | set(self._action.keys())
                | set(self._baselines.keys())
                | set(self._explain.keys())
            )
            return [x for x in k if not _is_bad_key(x)]

    def version(self, key: str) -> int:
        with self._lock:
            return int(self._version.get(key, 0))

    def latest_metrics(self) -> Optional[Dict[str, Any]]:
        with self._lock:
            return self._metrics

    def snapshot(self, key: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            if (
                key not in self._version
                and key not in self._features
                and key not in self._pred
                and key not in self._action
            ):
                return None
            return {
                "key": key,
                "features": self._features.get(key),
                "prediction": self._pred.get(key),
                "action": self._action.get(key),
                "baselines": self._baselines.get(key),
                "explanation": self._explain.get(key),
                "metrics": self._metrics,
                "updated_at_ms": int(time.time() * 1000),
            }

    def llm_context(self, key: str, include_metrics: bool = True) -> Optional[Dict[str, Any]]:
        """
        LLM-friendly grounded context bundle (no LLM call here).
        """
        snap = self.snapshot(key)
        if not snap:
            return None
        ctx = {
            "key": key,
            "features": snap.get("features"),
            "prediction": snap.get("prediction"),
            "action": snap.get("action"),
            "baselines": snap.get("baselines"),
            "explanation": snap.get("explanation"),
        }
        if include_metrics:
            ctx["metrics"] = snap.get("metrics")
        return ctx

    # ---- internal ----
    def _bump(self, key: str) -> None:
        self._version[key] = int(self._version.get(key, 0)) + 1

    # ---- handlers (ALL accept topic,msg) ----
    def _on_features(self, topic: str, msg) -> None:
        try:
            payload = feature_deser(msg.value(), topic)
        except TypeError:
            try:
                payload = feature_deser(msg.value())
            except Exception:
                return
        except Exception:
            return

        if not isinstance(payload, dict) or not payload:
            return

        key = _choose_key_and_backfill(msg, payload)
        if not key:
            return

        with self._lock:
            self._features[key] = payload
            self._bump(key)

    def _on_pred(self, topic: str, msg) -> None:
        payload = _decode_json_value(msg)
        if not payload:
            return

        key = _choose_key_and_backfill(msg, payload)
        if not key:
            return

        with self._lock:
            self._pred[key] = payload
            self._bump(key)

    def _on_action(self, topic: str, msg) -> None:
        payload = _decode_json_value(msg)
        if not payload:
            return

        key = _choose_key_and_backfill(msg, payload)
        if not key:
            return

        with self._lock:
            self._action[key] = payload
            self._bump(key)

    def _on_baseline(self, topic: str, msg) -> None:
        payload = _decode_json_value(msg)
        if not payload:
            return

        key = _choose_key_and_backfill(msg, payload)
        if not key:
            return

        bid = str(payload.get("baseline_id", "unknown"))
        with self._lock:
            self._baselines.setdefault(key, {})
            self._baselines[key][bid] = payload
            self._bump(key)

    def _on_explain(self, topic: str, msg) -> None:
        payload = _decode_json_value(msg)
        if not payload:
            return

        key = _choose_key_and_backfill(msg, payload)
        if not key:
            return

        with self._lock:
            self._explain[key] = payload
            self._bump(key)

    def _on_metrics(self, topic: str, msg) -> None:
        payload = _decode_json_value(msg)
        if not payload:
            return
        with self._lock:
            self._metrics = payload

    # ---- consumer loop ----
    def _consume_loop(self, topic: str, handler: Callable[[str, Any], None]) -> None:
        gid = f"panoptyx-api-{topic.replace('.', '-')[:40]}-{self._run_id}"
        try:
            c = Consumer(_kafka_conf(gid))
            c.subscribe([topic])
            print("[api_gateway] consuming", topic, "group", gid)
            while True:
                msg = c.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    continue
                handler(topic, msg)
        except Exception as e:
            print(f"[api_gateway] consumer thread for {topic} died:", repr(e))
            return
