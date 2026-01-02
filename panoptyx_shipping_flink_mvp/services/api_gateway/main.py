"""
API Gateway for Panoptyx Shipping (React-friendly).

Exposes REST + optional WebSocket API aggregating the latest Kafka topic values
(features, predictions, actions, baselines, explanations, metrics)
into one JSON payload per lane|region.

Adds:
  POST /shipping/explain   - grounded natural-language explanation (LLM optional)
  POST /shipping/regret    - per-key regret vs baselines (and optional LLM narration)

Run:
  set -a; source .env; set +a
  python -m uvicorn services.api_gateway.main:app --host 0.0.0.0 --port 8080
"""

from __future__ import annotations

import json
import os
import time
import threading
from typing import Any, Dict, Optional, List, Literal

import requests
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from .state import ShippingState


# -----------------------------
# Models
# -----------------------------

class StateResponse(BaseModel):
    key: str
    features: Optional[Dict[str, Any]] = None
    prediction: Optional[Dict[str, Any]] = None
    action: Optional[Dict[str, Any]] = None
    baselines: Optional[Dict[str, Dict[str, Any]]] = None
    explanation: Optional[Dict[str, Any]] = None
    metrics: Optional[Dict[str, Any]] = None
    updated_at_ms: int


class ExplainRequest(BaseModel):
    key: str = Field(..., description="lane_id|region, e.g. L1|US-NY")
    question: str = Field(default="Explain what is happening for this lane/region and why the chosen action makes sense.")
    include_metrics: bool = True


class ExplainResponse(BaseModel):
    key: str
    answer: str
    used_llm: bool
    updated_at_ms: int
    context: Dict[str, Any]


class RegretRequest(BaseModel):
    key: str = Field(..., description="lane_id|region, e.g. L1|US-NY")
    objective: Literal["balanced", "sla", "cost"] = "balanced"
    include_llm: bool = False


class RegretResponse(BaseModel):
    key: str
    objective: str
    p_sla_breach_est: float
    best_policy: str
    policies: Dict[str, Dict[str, Any]]
    used_llm: bool = False
    narrative: Optional[str] = None
    updated_at_ms: int


# -----------------------------
# App
# -----------------------------

app = FastAPI(title="Panoptyx Shipping API", version="0.2.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=os.getenv("CORS_ALLOW_ORIGINS", "*").split(","),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

state = ShippingState()
_started = False
_lock = threading.Lock()


@app.on_event("startup")
def _startup():
    global _started
    with _lock:
        if _started:
            return
        state.start()
        _started = True


# -----------------------------
# Helpers: LLM (optional)
# -----------------------------

def _bool_env(name: str, default: bool = False) -> bool:
    v = (os.getenv(name, "") or "").strip().lower()
    if not v:
        return default
    return v in {"1", "true", "yes", "y", "on"}


def _vertex_gemini_generate(prompt: str) -> Optional[str]:
    """
    Optional Gemini-on-Vertex call. Returns text or None if disabled/unavailable.
    Uses google-auth ADC if present (gcloud auth application-default login).
    """
    if not _bool_env("LLM_ENABLED", False):
        return None

    project = (os.getenv("GCP_PROJECT_ID") or os.getenv("GCP_PROJECT") or "").strip()
    location = (os.getenv("GCP_LOCATION") or "us-central1").strip()
    model = (os.getenv("VERTEX_GEMINI_MODEL") or "gemini-1.5-flash-002").strip()

    if not project:
        return None

    try:
        import google.auth
        import google.auth.transport.requests
    except Exception:
        return None

    try:
        credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
        auth_req = google.auth.transport.requests.Request()
        credentials.refresh(auth_req)
        token = credentials.token
    except Exception:
        return None

    url = (
        f"https://{location}-aiplatform.googleapis.com/v1/projects/{project}/locations/{location}"
        f"/publishers/google/models/{model}:generateContent"
    )

    payload = {
        "contents": [
            {"role": "user", "parts": [{"text": prompt}]}
        ]
    }

    try:
        r = requests.post(url, headers={"Authorization": f"Bearer {token}"}, json=payload, timeout=20)
        if r.status_code != 200:
            return None
        data = r.json()
        return (
            data.get("candidates", [{}])[0]
                .get("content", {})
                .get("parts", [{}])[0]
                .get("text")
        )
    except Exception:
        return None


def _explain_prompt(context: Dict[str, Any], question: str) -> str:
    """
    Grounded prompt: forces citations to fields inside context JSON.
    """
    ctx = json.dumps(context, ensure_ascii=False, separators=(",", ":"), default=str)
    return f"""You are an operations copilot for a shipping network.

You MUST stay grounded in the provided JSON context only.
- If a detail is not present in the JSON, say "Not in context".
- When you make a claim, cite it by referencing the JSON path, e.g. context.features.pressure_proxy or context.action.reason.
- Keep it concise (8-12 bullet points max).

User question:
{question}

JSON context:
{ctx}
"""


# -----------------------------
# Helpers: regret (per-key)
# -----------------------------

def _clip(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def _norm_action(a: Optional[str]) -> str:
    if not a:
        return "HOLD"
    s = str(a).upper()
    if "EXPED" in s:
        return "EXPEDITE"
    if "FAST" in s:
        return "EXPEDITE"
    if "REROUTE" in s:
        return "REROUTE"
    if "HOLD" in s or "WAIT" in s:
        return "HOLD"
    return s


def _p_sla_breach_from_features(feat: Dict[str, Any]) -> float:
    # mirrors services/shipping_evaluator (simple calibrated proxy)
    eta = float(feat.get("eta_late_rate_1m") or 0.0)
    pressure = float(feat.get("pressure_proxy") or 0.0)
    p = 0.05 + 0.7 * eta + 0.25 * min(1.0, pressure * 20.0)
    return _clip(p, 0.01, 0.95)


def _p_after_action(p: float, action: str) -> float:
    if action == "HOLD":
        return p
    if action == "REROUTE":
        return _clip(p * 0.60, 0.0, 1.0)
    if action == "EXPEDITE":
        return _clip(p * 0.35, 0.0, 1.0)
    return p


def _loss_params(objective: str) -> Dict[str, float]:
    # overridable from env
    cost_hold = float(os.getenv("COST_HOLD", "10.0"))
    cost_reroute = float(os.getenv("COST_REROUTE", "60.0"))
    cost_expedite = float(os.getenv("COST_EXPEDITE", "140.0"))

    pen_bal = float(os.getenv("SLA_PENALTY", "1000.0"))
    pen_sla = float(os.getenv("SLA_PENALTY_SLA_OBJ", "2000.0"))
    pen_cost = float(os.getenv("SLA_PENALTY_COST_OBJ", "500.0"))

    penalty = pen_bal
    if objective == "sla":
        penalty = pen_sla
    elif objective == "cost":
        penalty = pen_cost

    return {
        "cost_hold": cost_hold,
        "cost_reroute": cost_reroute,
        "cost_expedite": cost_expedite,
        "penalty": penalty,
    }


def _expected_loss(p: float, action: str, params: Dict[str, float]) -> float:
    if action == "HOLD":
        c = params["cost_hold"]
    elif action == "REROUTE":
        c = params["cost_reroute"]
    else:
        c = params["cost_expedite"]
    return c + params["penalty"] * _p_after_action(p, action)


# -----------------------------
# Routes (existing)
# -----------------------------

@app.get("/health")
def health():
    return {"ok": True, "ts": int(time.time() * 1000)}


@app.get("/shipping/keys")
def list_keys(limit: int = 200):
    keys = state.keys()
    keys.sort()
    return {"keys": keys[:limit], "count": len(keys)}


@app.get("/shipping/state", response_model=StateResponse)
def get_state(key: str = Query(..., description="lane_id|region, e.g. L1|US-NY")):
    snap = state.snapshot(key)
    if not snap:
        return StateResponse(key=key, updated_at_ms=int(time.time() * 1000))
    return StateResponse(**snap)


@app.get("/shipping/state/{lane_id}/{region}", response_model=StateResponse)
def get_state_by_parts(lane_id: str, region: str):
    key = f"{lane_id}|{region}"
    snap = state.snapshot(key)
    if not snap:
        return StateResponse(key=key, updated_at_ms=int(time.time() * 1000))
    return StateResponse(**snap)


@app.get("/shipping/metrics")
def get_metrics():
    m = state.latest_metrics()
    return {"metrics": m, "updated_at_ms": int(time.time() * 1000)}


# -----------------------------
# New: POST /shipping/explain
# -----------------------------

@app.post("/shipping/explain", response_model=ExplainResponse)
def shipping_explain(req: ExplainRequest):
    snap = state.snapshot(req.key)
    if not snap:
        raise HTTPException(status_code=404, detail=f"No state yet for key={req.key}")

    ctx = {
        "key": req.key,
        "features": snap.get("features"),
        "prediction": snap.get("prediction"),
        "action": snap.get("action"),
        "baselines": snap.get("baselines"),
        "explanation": snap.get("explanation"),
    }
    if req.include_metrics:
        ctx["metrics"] = snap.get("metrics")

    prompt = _explain_prompt({"context": ctx}, req.question)
    llm_text = _vertex_gemini_generate(prompt)

    if llm_text:
        return ExplainResponse(
            key=req.key,
            answer=llm_text,
            used_llm=True,
            updated_at_ms=int(time.time() * 1000),
            context=ctx,
        )

    # Fallback (no LLM): grounded template
    feat = ctx.get("features") or {}
    act = ctx.get("action") or {}
    answer = (
        f"- key: {req.key}\n"
        f"- orders_1m={feat.get('orders_1m')} units_1m={feat.get('units_1m')} pressure_proxy={feat.get('pressure_proxy')}\n"
        f"- eta_late_rate_1m={feat.get('eta_late_rate_1m')} (context.features.eta_late_rate_1m)\n"
        f"- chosen_action={act.get('action')} reasons={act.get('reason')} (context.action.*)\n"
        f"- note: LLM disabled/unavailable; this is a deterministic, context-only explanation.\n"
    )

    return ExplainResponse(
        key=req.key,
        answer=answer,
        used_llm=False,
        updated_at_ms=int(time.time() * 1000),
        context=ctx,
    )


# -----------------------------
# New: POST /shipping/regret
# -----------------------------

@app.post("/shipping/regret", response_model=RegretResponse)
def shipping_regret(req: RegretRequest):
    snap = state.snapshot(req.key)
    if not snap or not snap.get("features"):
        raise HTTPException(status_code=404, detail=f"No features yet for key={req.key}")

    feat = snap["features"]
    p = _p_sla_breach_from_features(feat)
    params = _loss_params(req.objective)

    policies: Dict[str, Dict[str, Any]] = {}

    # model policy
    model_action = _norm_action((snap.get("action") or {}).get("action"))
    model_loss = _expected_loss(p, model_action, params)
    policies["model"] = {"action": model_action, "expected_loss": model_loss}

    # baselines
    baselines = snap.get("baselines") or {}
    for bid, b in baselines.items():
        a = _norm_action(b.get("action"))
        policies[f"baseline:{bid}"] = {"action": a, "expected_loss": _expected_loss(p, a, params)}

    # pick best
    best_policy = min(policies.items(), key=lambda kv: kv[1]["expected_loss"])[0]
    best_loss = policies[best_policy]["expected_loss"]

    # compute regret
    for v in policies.values():
        v["regret"] = float(v["expected_loss"] - best_loss)

    narrative = None
    used_llm = False
    if req.include_llm:
        ctx = {"key": req.key, "p_sla_breach_est": p, "objective": req.objective, "policies": policies, "best_policy": best_policy}
        prompt = _explain_prompt({"context": ctx}, "Explain the regret table and what the operator should do next.")
        narrative = _vertex_gemini_generate(prompt)
        used_llm = bool(narrative)

    return RegretResponse(
        key=req.key,
        objective=req.objective,
        p_sla_breach_est=float(p),
        best_policy=best_policy,
        policies=policies,
        used_llm=used_llm,
        narrative=narrative,
        updated_at_ms=int(time.time() * 1000),
    )


# -----------------------------
# WebSocket (optional)
# -----------------------------

@app.websocket("/ws")
async def ws(websocket: WebSocket, key: str):
    """
    WebSocket stream for a single lane|region.
    If state.version() exists, pushes on version change; otherwise pushes every ~1s.
    """
    await websocket.accept()
    last_ver = -1
    has_version = hasattr(state, "version")
    try:
        while True:
            if has_version:
                ver = state.version(key)  # type: ignore[attr-defined]
                if ver != last_ver:
                    last_ver = ver
                    snap = state.snapshot(key) or {"key": key, "updated_at_ms": int(time.time() * 1000)}
                    await websocket.send_json(snap)
            else:
                snap = state.snapshot(key) or {"key": key, "updated_at_ms": int(time.time() * 1000)}
                await websocket.send_json(snap)

            # simple client ping/pong
            await websocket.receive_text()
    except WebSocketDisconnect:
        return
    except Exception:
        return
