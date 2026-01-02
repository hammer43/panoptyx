"""Evaluator for Panoptyx Shipping (baselines + Brier + regret).

Goal: make the "omniprediction" story demoable even with synthetic data.

Consumes:
  - panoptyx.shipping.features_1m.v1
  - panoptyx.shipping.predictions.v1
  - panoptyx.shipping.actions.v1
  - panoptyx.shipping.baseline_actions.v1

Produces:
  - panoptyx.shipping.metrics.v1

Notes:
  - For demo purposes, we *simulate* a ground-truth SLA miss label y in a deterministic way
    from the feature snapshot. This enables Brier/ECE + regret reporting without waiting for
    real delivery events.
  - If you later ingest real delivery/tracking outcomes, replace _simulate_label().
"""

import json
import os
import time
import math
import hashlib
from typing import Dict, Any, DefaultDict
from collections import defaultdict

from services.common.serde import make_feature_deserializer
from confluent_kafka import Consumer, Producer


BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "")
API_KEY = os.getenv("KAFKA_API_KEY", "")
API_SECRET = os.getenv("KAFKA_API_SECRET", "")

feature_deser = make_feature_deserializer()

TOPIC_FEATURES = os.getenv("TOPIC_FEATURES", "panoptyx.shipping.features_1m.v1")
TOPIC_PRED = os.getenv("TOPIC_PREDICTIONS", "panoptyx.shipping.predictions.v1")
TOPIC_ACTIONS = os.getenv("TOPIC_ACTIONS", "panoptyx.shipping.actions.v1")
TOPIC_BASELINES = os.getenv("TOPIC_BASELINES", "panoptyx.shipping.baseline_actions.v1")
TOPIC_METRICS = os.getenv("TOPIC_METRICS", "panoptyx.shipping.metrics.v1")

# Label simulation coefficients (logistic model on proxies)
SIM_A = float(os.getenv("SIM_A_PRESSURE", "1.8"))
SIM_B = float(os.getenv("SIM_B_ETA_LATE", "2.2"))
SIM_C = float(os.getenv("SIM_C_BIAS", "1.2"))  # larger -> fewer misses

# Counterfactual effect sizes (how actions reduce late probability)
DELTA_REROUTE = float(os.getenv("DELTA_REROUTE", "0.10"))
DELTA_EXPEDITE = float(os.getenv("DELTA_EXPEDITE", "0.25"))

# Action costs (abstract units)
COST_HOLD = float(os.getenv("COST_HOLD", "0.0"))
COST_REROUTE = float(os.getenv("COST_REROUTE", "0.4"))
COST_EXPEDITE = float(os.getenv("COST_EXPEDITE", "0.9"))

# Late penalties per objective
PENALTY_LATE_PROFIT = float(os.getenv("PENALTY_LATE_PROFIT", "1.0"))
PENALTY_LATE_SPEED = float(os.getenv("PENALTY_LATE_SPEED", "3.0"))
PENALTY_LATE_BALANCED = float(os.getenv("PENALTY_LATE_BALANCED", "2.0"))

# Reporting cadence
PRINT_EVERY = int(os.getenv("PRINT_EVERY", "50"))
EMIT_EVERY = int(os.getenv("EMIT_EVERY", "100"))


def _kafka_common_conf() -> Dict[str, str]:
    if not BOOTSTRAP or not API_KEY or not API_SECRET:
        raise RuntimeError("Missing Confluent Cloud config. Set KAFKA_BOOTSTRAP_SERVERS, KAFKA_API_KEY, KAFKA_API_SECRET.")
    return {
        "bootstrap.servers": BOOTSTRAP,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": API_KEY,
        "sasl.password": API_SECRET,
        "broker.address.family": "v4",
        "client.dns.lookup": "use_all_dns_ips",

    }


def _consumer(group_id: str) -> Consumer:
    conf = _kafka_common_conf()
    conf.update({
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    return Consumer(conf)


def _producer() -> Producer:
    return Producer(_kafka_common_conf())


def _sigmoid(x: float) -> float:
    # stable sigmoid
    if x >= 0:
        z = math.exp(-x)
        return 1 / (1 + z)
    z = math.exp(x)
    return z / (1 + z)


def _p_true_from_features(feat: Dict[str, Any]) -> float:
    pressure = float(feat.get("pressure_proxy", 0.0))
    eta_late = float(feat.get("eta_late_rate_1m", 0.0))
    # squash pressure into a more stable range
    pressure_s = min(2.5, max(0.0, pressure))
    x = SIM_A * (pressure_s - 0.7) + SIM_B * (eta_late - 0.2) - SIM_C
    return float(min(0.98, max(0.02, _sigmoid(x))))


def _p_true_given_action(p_true: float, action: str) -> float:
    a = (action or "HOLD").upper()
    if a == "EXPEDITE":
        return max(0.0, p_true - DELTA_EXPEDITE)
    if a == "REROUTE":
        return max(0.0, p_true - DELTA_REROUTE)
    return p_true


def _action_cost(action: str) -> float:
    a = (action or "HOLD").upper()
    if a == "EXPEDITE":
        return COST_EXPEDITE
    if a == "REROUTE":
        return COST_REROUTE
    return COST_HOLD


def _simulate_label(key: str, window_end: Any, p_true: float) -> int:
    """Deterministic Bernoulli sample y~Bern(p_true) based on (key,window_end)."""
    s = f"{key}|{window_end}"
    h = hashlib.sha256(s.encode("utf-8")).hexdigest()
    # use first 8 hex chars as int seed
    seed = int(h[:8], 16)
    # map seed -> [0,1)
    u = (seed % 10_000_000) / 10_000_000.0
    return 1 if u < p_true else 0


def _loss(p_true_action: float, action: str, penalty_late: float) -> float:
    return _action_cost(action) + penalty_late * p_true_action


def _regret_for_action(p_true: float, action: str, penalty: float) -> float:
    actions = ["HOLD", "REROUTE", "EXPEDITE"]
    losses = []
    for a in actions:
        losses.append(_loss(_p_true_given_action(p_true, a), a, penalty))
    best = min(losses)
    chosen = _loss(_p_true_given_action(p_true, action), action, penalty)
    return max(0.0, chosen - best)


class RunningMetrics:
    def __init__(self) -> None:
        self.n = 0
        self.brier_sum = 0.0
        self.abs_ece_sum = 0.0  # computed from bins at report time
        self.bin_count = [0]*10
        self.bin_pred_sum = [0.0]*10
        self.bin_obs_sum = [0.0]*10

        # regrets (model + baselines)
        self.regrets = defaultdict(lambda: {"profit":0.0, "speed":0.0, "balanced":0.0, "n":0})

    def add_prediction(self, p_pred: float, y: int) -> None:
        self.n += 1
        self.brier_sum += (p_pred - y) ** 2
        b = min(9, max(0, int(p_pred * 10)))
        self.bin_count[b] += 1
        self.bin_pred_sum[b] += p_pred
        self.bin_obs_sum[b] += y

    def add_regret(self, who: str, p_true: float, action: str) -> None:
        self.regrets[who]["profit"] += _regret_for_action(p_true, action, PENALTY_LATE_PROFIT)
        self.regrets[who]["speed"] += _regret_for_action(p_true, action, PENALTY_LATE_SPEED)
        self.regrets[who]["balanced"] += _regret_for_action(p_true, action, PENALTY_LATE_BALANCED)
        self.regrets[who]["n"] += 1

    def snapshot(self) -> Dict[str, Any]:
        ece = 0.0
        for i in range(10):
            c = self.bin_count[i]
            if c <= 0:
                continue
            avg_p = self.bin_pred_sum[i] / c
            avg_y = self.bin_obs_sum[i] / c
            ece += abs(avg_p - avg_y) * (c / max(1, self.n))

        out = {
            "samples": self.n,
            "brier": (self.brier_sum / max(1, self.n)),
            "ece": ece,
            "regret": {},
        }
        for who, vals in self.regrets.items():
            n = max(1, vals["n"])
            out["regret"][who] = {
                "profit": vals["profit"] / n,
                "speed": vals["speed"] / n,
                "balanced": vals["balanced"] / n,
                "n": vals["n"],
            }
        return out


def main() -> None:
    cons = _consumer("panoptyx-shipping-evaluator")
    prod = _producer()
    cons.subscribe([TOPIC_FEATURES, TOPIC_PRED, TOPIC_ACTIONS, TOPIC_BASELINES])

    # state keyed by lane|region|window_end
    state: Dict[str, Dict[str, Any]] = {}
    metrics = RunningMetrics()

    print("Shipping evaluator running.")
    print(f"Consuming: {TOPIC_FEATURES}, {TOPIC_PRED}, {TOPIC_ACTIONS}, {TOPIC_BASELINES}")
    print(f"Producing: {TOPIC_METRICS}")

    while True:
        msg = cons.poll(1.0)
        if not msg:
            continue
        if msg.error():
            continue

        try:
            topic = msg.topic()
            payload = feature_deser(msg.value(), TOPIC_FEATURES)

            lane = payload.get("lane_id")
            region = payload.get("region")
            window_end = payload.get("window_end")
            key = f"{lane}|{region}"
            sid = f"{key}|{window_end}"

            rec = state.get(sid)
            if rec is None:
                rec = {"baselines": {}}
                state[sid] = rec

            if topic == TOPIC_FEATURES:
                rec["feat"] = payload
            elif topic == TOPIC_PRED:
                rec["pred"] = payload
            elif topic == TOPIC_ACTIONS:
                rec["action"] = payload
            elif topic == TOPIC_BASELINES:
                rec["baselines"][payload.get("baseline_id", "unknown")] = payload

            # Once we have features + prediction + action + at least one baseline, evaluate.
            if "feat" in rec and "pred" in rec and "action" in rec and rec["baselines"]:
                feat = rec["feat"]
                pred = rec["pred"]
                action = rec["action"]
                baselines = rec["baselines"]

                p_true = _p_true_from_features(feat)
                y = _simulate_label(key, window_end, p_true)

                p_pred = float(pred.get("sla_miss_prob_1h", 0.0))
                p_pred = max(0.0, min(1.0, p_pred))
                metrics.add_prediction(p_pred, y)

                # regret comparisons
                metrics.add_regret("model_policy", p_true, str(action.get("action", "HOLD")))

                for bid, b in baselines.items():
                    metrics.add_regret(f"baseline:{bid}", p_true, str(b.get("action", "HOLD")))

                # cleanup old state to prevent unbounded growth
                if len(state) > 5000:
                    # drop ~half oldest keys (unordered but fine for demo)
                    for k in list(state.keys())[:2500]:
                        state.pop(k, None)

                # reporting
                if metrics.n % PRINT_EVERY == 0:
                    snap = metrics.snapshot()
                    print(f"[metrics] n={snap['samples']} brier={snap['brier']:.4f} ece={snap['ece']:.4f} "
                          f"regret(model)={snap['regret'].get('model_policy',{})}")

                if metrics.n % EMIT_EVERY == 0:
                    snap = metrics.snapshot()
                    snap["event_ts_ms"] = int(time.time() * 1000)
                    prod.produce(TOPIC_METRICS, key=b"shipping", value=json.dumps(snap).encode("utf-8"))
                    prod.poll(0)

        except Exception:
            continue


if __name__ == "__main__":
    main()