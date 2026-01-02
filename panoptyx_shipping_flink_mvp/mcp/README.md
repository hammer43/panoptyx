# Panoptyx MCP Hook

Confluent highlights MCP (Model Context Protocol) as a way to plug streaming systems into an AI workflow.
This repo includes a **minimal MCP-style server skeleton** so an agent can query Panoptyx state as *tools*.

## What this is (MVP)
- `panoptyx_mcp_server.py` implements a tiny JSON-RPC 2.0 server over **stdio**.
- It exposes a few "tools" like:
  - `get_latest_action(product_id, region)`
  - `get_latest_features(product_id, region)`
  - `top_pressure(limit)`
- Internally it reads the latest cached state from Kafka topics (same env vars as the LLM API).

## How to run
1) Ensure your `.env` includes Confluent Cloud credentials:
   - `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_API_KEY`, `KAFKA_API_SECRET`
2) Run:
```bash
python -m mcp.panoptyx_mcp_server
```
3) Send JSON-RPC requests via stdin (one per line).

## How this connects to Confluent's MCP server
Confluent also publishes an MCP server for Confluent resources. You can run *both*:
- Confluent MCP server: cluster/topic/schema administration tools
- Panoptyx MCP server (this repo): domain tools (pressure/actions/explanations)

In an AI app, you register both toolsets so the agent can:
- inspect / manage streams (Confluent MCP)
- reason over business state (Panoptyx MCP)
