"""Train LightGBM models for Panoptyx Shipping.

Outputs (in models/):
  - volume_q10.txt, volume_q50.txt, volume_q90.txt (quantile regressors)
  - sla_miss_classifier.txt (binary classifier)

Also writes:
  - ml/metrics.json (pinball loss, interval coverage, Brier, ECE)
"""

import argparse
import json
import math
import os
from pathlib import Path

import numpy as np
import pandas as pd
import lightgbm as lgb
from sklearn.metrics import brier_score_loss
from sklearn.model_selection import train_test_split


def make_synth(days: int = 7, lanes: int = 8, seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    minutes = days * 24 * 60
    lane_ids = [f"L{i+1}" for i in range(min(lanes, 12))]
    regions = ["US-NY", "US-CA", "CA-ON", "TX"]

    rows = []
    for lane in lane_ids:
        for region in regions:
            base = rng.uniform(20, 80)  # base hourly units
            cap_base = rng.uniform(80, 160)
            late_base = rng.uniform(0.02, 0.12)
            for t in range(minutes):
                hour = (t // 60) % 24
                dow = (t // (60 * 24)) % 7
                season = 1.0 + 0.25 * math.sin(2 * math.pi * hour / 24.0) + 0.1 * (dow in (5, 6))

                shock = 1.0
                if rng.random() < 0.001:
                    shock *= rng.uniform(1.5, 3.0)

                cap_shock = rng.uniform(0.4, 0.8) if rng.random() < 0.001 else 1.0

                cap_1h = max(10.0, cap_base * cap_shock + rng.normal(0, 5))
                units_1m = max(0.0, (base * season / 60.0) * shock + rng.normal(0, 0.8))
                pressure = (units_1m * 60.0) / cap_1h

                eta_late_rate_1m = float(np.clip(late_base + 0.15 * (pressure - 0.5) + rng.normal(0, 0.02), 0, 1))

                # label: SLA miss in next hour (prob increases with pressure + late_rate)
                p_miss = float(np.clip(0.05 + 0.35 * max(0, pressure - 0.6) + 0.5 * eta_late_rate_1m, 0, 1))
                sla_miss_1h = rng.random() < p_miss

                # target: volume next 60 minutes (sum of future units); approximate
                vol_next_60 = max(0.0, base * season * shock + rng.normal(0, 8))

                rows.append(
                    {
                        "lane_id": lane,
                        "region": region,
                        "minute_idx": t,
                        "hour": hour,
                        "dow": dow,
                        "units_1m": units_1m,
                        "orders_1m": max(0, int(units_1m / 3 + rng.normal(0, 0.2))),
                        "carrier_capacity_1h": cap_1h,
                        "pressure_proxy": pressure,
                        "eta_late_rate_1m": eta_late_rate_1m,
                        "vol_next_60": vol_next_60,
                        "sla_miss_1h": int(sla_miss_1h),
                    }
                )
    return pd.DataFrame(rows)


def ece_score(y_true: np.ndarray, p: np.ndarray, n_bins: int = 10) -> float:
    bins = np.linspace(0.0, 1.0, n_bins + 1)
    ece = 0.0
    for i in range(n_bins):
        lo, hi = bins[i], bins[i + 1]
        mask = (p >= lo) & (p < hi) if i < n_bins - 1 else (p >= lo) & (p <= hi)
        if mask.sum() == 0:
            continue
        acc = y_true[mask].mean()
        conf = p[mask].mean()
        ece += (mask.sum() / len(p)) * abs(acc - conf)
    return float(ece)


def pinball(y: np.ndarray, yhat: np.ndarray, q: float) -> float:
    d = y - yhat
    return float(np.mean(np.maximum(q * d, (q - 1) * d)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--model_dir", default="models")
    args = ap.parse_args()

    df = make_synth(days=args.days)

    X = pd.get_dummies(
        df[
            [
                "lane_id",
                "region",
                "hour",
                "dow",
                "units_1m",
                "orders_1m",
                "carrier_capacity_1h",
                "pressure_proxy",
                "eta_late_rate_1m",
            ]
        ],
        columns=["lane_id", "region"],
    )
    y_vol = df["vol_next_60"].values
    y_sla = df["sla_miss_1h"].values

    X_train, X_test, yv_train, yv_test, ys_train, ys_test = train_test_split(
        X, y_vol, y_sla, test_size=0.2, random_state=42
    )

    Path(args.model_dir).mkdir(parents=True, exist_ok=True)

    metrics = {"volume": {}, "sla": {}}

    # Quantile models for volume
    for q in [0.1, 0.5, 0.9]:
        params = {
            "objective": "quantile",
            "alpha": q,
            "learning_rate": 0.08,
            "num_leaves": 63,
            "min_data_in_leaf": 50,
            "feature_fraction": 0.9,
            "bagging_fraction": 0.8,
            "bagging_freq": 1,
            "verbose": -1,
        }
        dtrain = lgb.Dataset(X_train, label=yv_train)
        model = lgb.train(params, dtrain, num_boost_round=250)
        out_path = os.path.join(args.model_dir, f"volume_q{int(q*100):02d}.txt")
        model.save_model(out_path)

        preds = model.predict(X_test)
        metrics["volume"][f"pinball_q{int(q*100):02d}"] = pinball(yv_test, preds, q)

    # Interval coverage (q10/q90)
    m10 = lgb.Booster(model_file=os.path.join(args.model_dir, "volume_q10.txt"))
    m90 = lgb.Booster(model_file=os.path.join(args.model_dir, "volume_q90.txt"))
    p10 = m10.predict(X_test)
    p90 = m90.predict(X_test)
    metrics["volume"]["interval_80_coverage"] = float(np.mean((yv_test >= p10) & (yv_test <= p90)))

    # SLA classifier
    params_c = {
        "objective": "binary",
        "learning_rate": 0.05,
        "num_leaves": 31,
        "min_data_in_leaf": 80,
        "feature_fraction": 0.9,
        "bagging_fraction": 0.8,
        "bagging_freq": 1,
        "metric": "binary_logloss",
        "verbose": -1,
    }
    dtrain_c = lgb.Dataset(X_train, label=ys_train)
    clf = lgb.train(params_c, dtrain_c, num_boost_round=300)
    clf_path = os.path.join(args.model_dir, "sla_miss_classifier.txt")
    clf.save_model(clf_path)

    p = clf.predict(X_test)
    metrics["sla"]["brier"] = float(brier_score_loss(ys_test, p))
    metrics["sla"]["ece_10bins"] = ece_score(ys_test.astype(float), p.astype(float), n_bins=10)

    out_metrics = os.path.join("ml", "metrics.json")
    with open(out_metrics, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2)

    print("Saved models to:", args.model_dir)
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()
