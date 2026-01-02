#!/usr/bin/env bash
set -euo pipefail

# ---- Vertex / Gemini ----
export GCP_PROJECT_ID="panoptyx"          # must match your real GCP project id
export GCP_LOCATION="us-central1"         # ok
export VERTEX_GEMINI_MODEL="gemini-1.5-flash"  # ok IF your code accepts this exact name

# MUST be the full path to the service-account JSON (WSL path)
export GOOGLE_APPLICATION_CREDENTIALS="/mnt/c/Panoptyx/panoptyx_shipping_flink_mvp/panoptyx-db12b7f8131d.json"

export LLM_ENABLED="true"

echo "GCP_PROJECT_ID=$GCP_PROJECT_ID"
echo "GCP_LOCATION=$GCP_LOCATION"
echo "VERTEX_GEMINI_MODEL=$VERTEX_GEMINI_MODEL"
echo "GOOGLE_APPLICATION_CREDENTIALS=$GOOGLE_APPLICATION_CREDENTIALS"
test -f "$GOOGLE_APPLICATION_CREDENTIALS" && echo "✅ SA key file found" || (echo "❌ SA key file NOT found"; exit 1)
