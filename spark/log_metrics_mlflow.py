"""Record this project's measured results in MLflow so they can be compared in a UI.

Only numbers that were actually measured are logged. Sources:

* defect detection, blind pandas detector: read from data/stress_output/hard/audit_blind.json
* defect detection, SQL rules: copied from docs/dbt-stress-test-results.md
* invoice extraction, gpt-4o-mini vs gpt-4o: copied from DESIGN.md (2026-11-30 run)
* Spark join experiment: read from data/stress_output/spark/spark_results.json if present

    python spark/log_metrics_mlflow.py
    mlflow ui --backend-store-uri sqlite:///mlflow.db     # http://127.0.0.1:5000
"""

from __future__ import annotations

import json
from pathlib import Path

import mlflow

REPO_ROOT = Path(__file__).resolve().parents[1]
STRESS = REPO_ROOT / "data" / "stress_output"

# docs/dbt-stress-test-results.md, "Defect detection" table (all 2M + 2M rows).
SQL_RESULTS = {
    "DUPLICATE_INVOICE": (60070, 54052, 54050),
    "FUEL_TIER_JUMP": (15705, 32753, 15255),
    "LATE_ARRIVAL": (39905, 38415, 38415),
    "MISSING_KEY": (33917, 33917, 33917),
    "TRUNCATED_FIELD": (44397, 44397, 44397),
}

# DESIGN.md, "Small vs large model" table.
EXTRACTION = {
    "gpt-4o-mini": dict(
        latency_p50_s=1.34,
        latency_p95_s=1.91,
        cost_per_1000_usd=0.14,
        fields_correct=25 / 25,
    ),
    "gpt-4o": dict(
        latency_p50_s=0.87,
        latency_p95_s=1.23,
        cost_per_1000_usd=2.33,
        fields_correct=25 / 25,
    ),
}


def ratio(num: int, den: int) -> float:
    return num / den if den else 0.0


def log_sql_rules() -> None:
    injected = sum(v[0] for v in SQL_RESULTS.values())
    flagged = sum(v[1] for v in SQL_RESULTS.values())
    caught = sum(v[2] for v in SQL_RESULTS.values())
    with mlflow.start_run(run_name="sql-rules-hard-4M"):
        mlflow.set_tags(
            {"detector": "sql_rules", "source": "docs/dbt-stress-test-results.md"}
        )
        mlflow.log_params({"rows_total": 4_000_000, "difficulty": "hard", "seed": 42})
        mlflow.log_metric("overall_recall", ratio(caught, injected))
        mlflow.log_metric("overall_precision", ratio(caught, flagged))
        for issue, (inj, flg, hit) in SQL_RESULTS.items():
            mlflow.log_metric(f"recall_{issue}", ratio(hit, inj))
            mlflow.log_metric(f"precision_{issue}", ratio(hit, flg))


def log_blind_detector() -> None:
    path = STRESS / "hard" / "audit_blind.json"
    if not path.exists():
        print(f"skip: {path} not found")
        return
    data = json.loads(path.read_text())
    with mlflow.start_run(run_name="pandas-blind-hard-4M"):
        mlflow.set_tags(
            {"detector": "pandas_blind", "source": str(path.relative_to(REPO_ROOT))}
        )
        mlflow.log_params(
            {
                "rows_total": data["rows_scanned"],
                "difficulty": data["difficulty"],
                "seed": 42,
            }
        )
        mlflow.log_metric("overall_recall", data["overall_recall"])
        mlflow.log_metric("overall_precision", data["overall_precision"])
        mlflow.log_metric("audit_seconds", data["audit_seconds"])
        for issue, m in data["per_issue"].items():
            mlflow.log_metric(f"recall_{issue}", m["recall"])
            mlflow.log_metric(f"precision_{issue}", m["precision"])


def log_extraction() -> None:
    for model, m in EXTRACTION.items():
        with mlflow.start_run(run_name=f"extraction-{model}"):
            mlflow.set_tags({"task": "invoice_extraction", "source": "DESIGN.md"})
            mlflow.log_params(
                {"model": model, "samples": 5, "reps": 5, "temperature": 0}
            )
            mlflow.log_metrics(m)


def log_spark() -> None:
    path = STRESS / "spark" / "spark_results.json"
    if not path.exists():
        print(f"skip: {path} not found (run spark/spark_reconciliation.py first)")
        return
    data = json.loads(path.read_text())
    skew = data.get("skew")
    if not skew:
        return
    for strategy in ("sort_merge", "broadcast"):
        runs = skew["runs"][strategy]
        with mlflow.start_run(run_name=f"spark-join-{strategy}"):
            mlflow.set_tags(
                {"task": "spark_join_skew", "source": str(path.relative_to(REPO_ROOT))}
            )
            mlflow.log_params(
                {
                    "strategy": strategy,
                    "fact_rows": skew["fact_rows"],
                    "ups_share_pct": skew["carrier_share_pct"].get("UPS"),
                    "spark_version": data["spark_version"],
                    "shuffle_partitions": data["shuffle_partitions"],
                    "adaptive_execution": data["adaptive_execution"],
                }
            )
            mlflow.log_metric(
                "median_wall_seconds", skew[f"{strategy}_median_wall_seconds"]
            )
            mlflow.log_metric("shuffle_read_mb", runs[-1]["shuffle_read_mb"])
            mlflow.log_metric("shuffle_write_mb", runs[-1]["shuffle_write_mb"])


def main() -> None:
    mlflow.set_tracking_uri(f"sqlite:///{REPO_ROOT / 'mlflow.db'}")
    mlflow.set_experiment("freight-billing-audit")
    log_sql_rules()
    log_blind_detector()
    log_extraction()
    log_spark()
    print("Logged. View with: mlflow ui --backend-store-uri sqlite:///mlflow.db")


if __name__ == "__main__":
    main()
