"""Minimal MCP-style server over stdio using JSON-RPC 2.0.

NOTE: This is a lightweight "hook" intended for hackathon demos and tool wiring.
Many MCP clients expect JSON-RPC-like request/response; this server reads one JSON per line on stdin
and writes one JSON per line to stdout.

Tools:
  - get_latest_action(product_id, region)
  - get_latest_features(product_id, region)
  - top_pressure(limit)

Env vars:
  - KAFKA_BOOTSTRAP_SERVERS / KAFKA_API_KEY / KAFKA_API_SECRET
  - TOPIC_FEATURES / TOPIC_ACTIONS
"""

import json
import os
import sys
import time
import threading
from typing import Dict, Any, Optional, Tuple, List

from confluent_kafka import Consumer


BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "")
API_KEY = os.getenv("KAFKA_API_KEY", "")
API_SECRET = os.getenv("KAFKA_API_SECRET", "")

FEATURES_TOPIC = os.getenv("TOPIC_FEATURES", "panoptyx.features_1m.v1")
ACTIONS_TOPIC = os.getenv("TOPIC_ACTIONS", "panoptyx.price_actions.v1")


def _conf(group_id: str) -> Dict[str, str]:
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


class Cache:
    def __init__(self) -> None:
        self.features: Dict[str, dict] = {}
        self.latest_action: Dict[str, dict] = {}

cache = Cache()


def _consume_forever() -> None:
    c_feat = Consumer(_conf("panoptyx-mcp-features"))
    c_act = Consumer(_conf("panoptyx-mcp-actions"))
    c_feat.subscribe([FEATURES_TOPIC])
    c_act.subscribe([ACTIONS_TOPIC])

    def pump(c: Consumer, handler):
        while True:
            msg = c.poll(1.0)
            if not msg:
                continue
            if msg.error():
                continue
            try:
                val = json.loads(msg.value().decode("utf-8"))
                handler(val)
            except Exception:
                continue

    def handle_feat(val: dict):
        k = _pk(val.get("product_id", ""), val.get("region", ""))
        cache.features[k] = val

    def handle_act(val: dict):
        k = _pk(val.get("product_id", ""), val.get("region", ""))
        cache.latest_action[k] = val

    threads = [
        threading.Thread(target=pump, args=(c_feat, handle_feat), daemon=True),
        threading.Thread(target=pump, args=(c_act, handle_act), daemon=True),
    ]
    for t in threads:
        t.start()

    while True:
        time.sleep(1)


def _reply(req_id: Any, result: Any = None, error: Optional[str] = None) -> dict:
    if error:
        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32000, "message": error}}
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def get_latest_action(product_id: str, region: str) -> dict:
    return cache.latest_action.get(_pk(product_id, region), {})


def get_latest_features(product_id: str, region: str) -> dict:
    return cache.features.get(_pk(product_id, region), {})


def top_pressure(limit: int = 5) -> list:
    items = []
    for k, feat in cache.features.items():
        p = feat.get("pressure_proxy")
        if p is not None:
            try:
                items.append((k, float(p)))
            except Exception:
                continue
    items.sort(key=lambda x: x[1], reverse=True)
    out = [{"key": k, "pressure_proxy": v} for k, v in items[: max(1, min(limit, 50))]]
    return out


METHODS = {
    "get_latest_action": get_latest_action,
    "get_latest_features": get_latest_features,
    "top_pressure": top_pressure,
}


def main() -> None:
    # Start consumers
    threading.Thread(target=_consume_forever, daemon=True).start()

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
            method = req.get("method")
            params = req.get("params", {}) or {}
            req_id = req.get("id")
            if method not in METHODS:
                sys.stdout.write(json.dumps(_reply(req_id, error=f"Unknown method: {method}")) + "\n")
                sys.stdout.flush()
                continue
            fn = METHODS[method]
            result = fn(**params)
            sys.stdout.write(json.dumps(_reply(req_id, result=result)) + "\n")
            sys.stdout.flush()
        except Exception as e:
            sys.stdout.write(json.dumps(_reply(None, error=str(e))) + "\n")
            sys.stdout.flush()


if __name__ == "__main__":
    main()
