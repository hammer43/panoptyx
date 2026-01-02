# Shipping baselines + omniprediction metrics (demo)

This repo includes a minimal baseline + evaluator so you can *show* omniprediction properties in a demo.

## What’s included

### Baselines (`services/shipping_baselines`)
Consumes `panoptyx.shipping.features_1m.v1` and emits baseline actions to:

- `panoptyx.shipping.baseline_actions.v1`

Baselines:
- `always_hold` — proxy for "cheapest"
- `threshold_expedite` — proxy for "fastest"
- `threshold_reroute` — proxy for a simple reroute playbook

### Evaluator (`services/shipping_evaluator`)
Consumes:
- features: `panoptyx.shipping.features_1m.v1`
- predictions: `panoptyx.shipping.predictions.v1`
- model actions: `panoptyx.shipping.actions.v1`
- baseline actions: `panoptyx.shipping.baseline_actions.v1`

Produces:
- `panoptyx.shipping.metrics.v1`

It reports:
- **Brier score** and a simple **ECE** (calibration) for `sla_miss_prob_1h`.
- **Regret across losses** (profit / speed / balanced) for the model policy vs baselines.

> Demo note: the evaluator uses a deterministic simulated label y derived from the feature snapshot.  
> If you later ingest real delivery outcomes (e.g., tracking webhooks), replace the label simulation with real labels.

## Quickstart (demo)
1. Run the shipping generator:
   - `python -m generator.producer_shipping --scenario baseline --rate 4`

2. Create features in ksqlDB:
   - run `ksqldb/setup_shipping.sql`

3. Start the shipping predictor:
   - `python -m services.shipping_predictor.main`

4. Start baselines:
   - `python -m services.shipping_baselines.main`

5. Start evaluator:
   - `python -m services.shipping_evaluator.main`

6. Tail metrics:
   - `python scripts/tail_topic.py --topic panoptyx.shipping.metrics.v1`
