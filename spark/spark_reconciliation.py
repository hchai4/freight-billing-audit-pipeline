"""Batch reconciliation on the 4M-row WMS/EDI stress data, plus a join-skew experiment.

Part 1 (``--mode reconcile``): match EDI invoice lines to WMS scans on
``tracking_id`` and count matches, unmatched lines, duplicates and overbilling.

Part 2 (``--mode skew``): the stress data is 100% UPS, so there is no real skew.
To create one on purpose, EDI lines are relabelled with a synthetic carrier
(UPS 60%, FEDEX 20%, DHL 12%, USPS 8%) and joined to a 4-row carrier-terms table
on ``carrier_code``. The same join runs as a sort-merge join (shuffles the big
side, so one task gets the UPS rows) and as a broadcast hash join (no shuffle).
The relabel and the terms table exist only for this experiment; they are not
audit findings.

Run from the repository root:

    python spark/spark_reconciliation.py --mode all --hold
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
import urllib.request
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATA = REPO_ROOT / "data" / "stress_output" / "dbt"
DEFAULT_OUT = REPO_ROOT / "data" / "stress_output" / "spark"

# (carrier, share of EDI lines in percent, fuel %, contract discount %)
CARRIER_TERMS = [
    ("UPS", 60, 0.12, 0.05),
    ("FEDEX", 20, 0.11, 0.04),
    ("DHL", 12, 0.10, 0.03),
    ("USPS", 8, 0.08, 0.00),
]

WMS_SCHEMA = T.StructType(
    [
        T.StructField("package_id", T.StringType()),
        T.StructField("tracking_id", T.StringType()),
        T.StructField("carrier_code", T.StringType()),
        T.StructField("service_level", T.StringType()),
        T.StructField("actual_scale_weight", T.DoubleType()),
        T.StructField("package_length_in", T.DoubleType()),
        T.StructField("package_width_in", T.DoubleType()),
        T.StructField("package_height_in", T.DoubleType()),
        T.StructField("origin_warehouse", T.StringType()),
        T.StructField("origin_zip", T.StringType()),
        T.StructField("dest_zip", T.StringType()),
        T.StructField("dest_address_type", T.StringType()),
        T.StructField("dest_address_cass_validated", T.StringType()),
        T.StructField("scan_timestamp", T.TimestampType()),
        T.StructField("dock_departure_timestamp", T.TimestampType()),
        T.StructField("expected_cost", T.DoubleType()),
        T.StructField("ingestion_timestamp", T.TimestampType()),
    ]
)

EDI_SCHEMA = T.StructType(
    [
        T.StructField("edi_record_id", T.StringType()),
        T.StructField("tracking_id", T.StringType()),
        T.StructField("carrier_invoice_id", T.StringType()),
        T.StructField("billed_weight", T.DoubleType()),
        T.StructField("base_rate", T.DoubleType()),
        T.StructField("fuel_surcharge", T.DoubleType()),
        T.StructField("total_billed_amount", T.DoubleType()),
        T.StructField("service_level_billed", T.StringType()),
        T.StructField("zone_billed", T.IntegerType()),
        T.StructField("dest_zip", T.StringType()),
        T.StructField("delivery_timestamp", T.TimestampType()),
        T.StructField("invoice_date", T.DateType()),
    ]
)


def build_spark(args: argparse.Namespace) -> SparkSession:
    # Spark starts Python workers from PATH by default, which may be a different
    # minor version than this interpreter. Pin both to the running interpreter.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    builder = (
        SparkSession.builder.appName("freight-spark-reconciliation")
        .master(args.master)
        .config("spark.driver.memory", args.driver_memory)
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # Adaptive execution would rewrite the join and hide the comparison.
        .config("spark.sql.adaptive.enabled", "false")
        # Strategy is chosen by hints, not by table size.
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_inputs(spark: SparkSession, data_dir: Path) -> tuple[DataFrame, DataFrame]:
    wms = spark.read.csv(
        str(data_dir / "wms_package_scans.csv"),
        header=True,
        schema=WMS_SCHEMA,
    )
    edi = spark.read.csv(
        str(data_dir / "ups_edi_invoices.csv"),
        header=True,
        schema=EDI_SCHEMA,
    )
    return wms, edi


# ---------------------------------------------------------------- part 1
def reconcile(spark: SparkSession, wms: DataFrame, edi: DataFrame) -> dict:
    sc = spark.sparkContext
    sc.setJobDescription("reconcile")
    started = time.perf_counter()

    wms_keyed = wms.select("tracking_id", "expected_cost", "actual_scale_weight")
    edi_counts = edi.groupBy("tracking_id").agg(F.count("*").alias("lines_for_key"))

    joined = (
        edi.join(edi_counts, "tracking_id")
        .join(wms_keyed, "tracking_id", "left")
        .withColumn("matched", F.col("expected_cost").isNotNull())
        .withColumn(
            "variance",
            F.round(F.col("total_billed_amount") - F.col("expected_cost"), 2),
        )
    )
    summary = joined.agg(
        F.count("*").alias("edi_lines"),
        F.sum(F.col("matched").cast("int")).alias("matched_lines"),
        F.sum((~F.col("matched")).cast("int")).alias("unmatched_lines"),
        F.sum((F.col("lines_for_key") > 1).cast("int")).alias("lines_sharing_a_key"),
        F.sum((F.col("variance") > 0.01).cast("int")).alias("overbilled_lines"),
        F.round(F.sum(F.when(F.col("variance") > 0.01, F.col("variance"))), 2).alias(
            "overbilled_usd"
        ),
    ).first()

    result = summary.asDict()
    result["wms_rows"] = wms.count()
    result["wall_seconds"] = round(time.perf_counter() - started, 2)
    return result


# ---------------------------------------------------------------- part 2
def with_synthetic_carrier(edi: DataFrame, replicate: int) -> DataFrame:
    bucket = F.pmod(F.xxhash64("edi_record_id"), F.lit(100))
    out = edi.withColumn(
        "carrier_code",
        F.when(bucket < 60, "UPS")
        .when(bucket < 80, "FEDEX")
        .when(bucket < 92, "DHL")
        .otherwise("USPS"),
    )
    if replicate > 1:
        out = out.withColumn("copy", F.explode(F.sequence(F.lit(1), F.lit(replicate))))
    return out


def terms_table(spark: SparkSession) -> DataFrame:
    # Built in SQL so no Python worker process is needed.
    values = ", ".join(f"('{c}', {f}D, {d}D)" for c, _share, f, d in CARRIER_TERMS)
    return spark.sql(
        f"SELECT * FROM VALUES {values} AS t(carrier_code, fuel_pct, discount_pct)"
    )


def join_job(fact: DataFrame, terms: DataFrame, strategy: str) -> None:
    right = F.broadcast(terms) if strategy == "broadcast" else terms.hint("merge")
    joined = fact.join(right, "carrier_code")
    (
        joined.select(
            "edi_record_id",
            (
                F.col("base_rate")
                * (1 + F.col("fuel_pct"))
                * (1 - F.col("discount_pct"))
            ).alias("expected_after_terms"),
        )
        .write.format("noop")
        .mode("overwrite")
        .save()
    )


def stage_metrics(spark: SparkSession, description: str) -> dict:
    """Read stage numbers for one labelled job from the Spark UI REST API."""
    sc = spark.sparkContext
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"

    def get(path: str):
        with urllib.request.urlopen(f"{base}/{path}", timeout=10) as resp:
            return json.load(resp)

    stages = [s for s in get("stages") if s.get("description") == description]
    out = {
        "stage_count": len(stages),
        "shuffle_read_mb": 0.0,
        "shuffle_write_mb": 0.0,
        "stages": [],
    }
    for s in stages:
        read_b = s.get("shuffleReadBytes", 0)
        write_b = s.get("shuffleWriteBytes", 0)
        out["shuffle_read_mb"] += read_b / 1e6
        out["shuffle_write_mb"] += write_b / 1e6
        entry = {
            "stage_id": s["stageId"],
            "name": s["name"][:60],
            "tasks": s["numTasks"],
            "shuffle_read_mb": round(read_b / 1e6, 1),
            "shuffle_write_mb": round(write_b / 1e6, 1),
        }
        # Per-task spread: with skew the slowest task dwarfs the median.
        summary = get(
            f"stages/{s['stageId']}/{s['attemptId']}/taskSummary" "?quantiles=0.5,1.0"
        )
        run_ms = summary["executorRunTime"]
        entry["task_run_ms_median"] = round(run_ms[0])
        entry["task_run_ms_max"] = round(run_ms[1])
        shuffle_rec = summary["shuffleReadMetrics"]["readRecords"]
        entry["records_read_median"] = round(shuffle_rec[0])
        entry["records_read_max"] = round(shuffle_rec[1])
        out["stages"].append(entry)
    out["shuffle_read_mb"] = round(out["shuffle_read_mb"], 1)
    out["shuffle_write_mb"] = round(out["shuffle_write_mb"], 1)
    return out


def skew_experiment(
    spark: SparkSession, edi: DataFrame, args: argparse.Namespace
) -> dict:
    sc = spark.sparkContext
    # Only the columns the join uses, so the cached table stays small.
    narrow = edi.select("edi_record_id", "base_rate")
    fact = with_synthetic_carrier(narrow, args.replicate).persist()
    terms = terms_table(spark)

    sc.setJobDescription("materialize fact table")
    fact_rows = fact.count()
    shares = {
        r["carrier_code"]: round(r["count"] / fact_rows * 100, 1)
        for r in fact.groupBy("carrier_code").count().collect()
    }

    runs: dict[str, list] = {"sort_merge": [], "broadcast": []}
    strategies = {"sort_merge": "sort_merge", "broadcast": "broadcast"}
    for round_no in range(args.warmups + args.repeat):
        warm = round_no < args.warmups
        for name, strategy in strategies.items():
            label = (
                f"skew-join:{name}:{'warmup' if warm else round_no - args.warmups + 1}"
            )
            sc.setJobDescription(label)
            t0 = time.perf_counter()
            join_job(fact, terms, strategy)
            wall = time.perf_counter() - t0
            if warm:
                continue
            m = stage_metrics(spark, label)
            m["wall_seconds"] = round(wall, 2)
            runs[name].append(m)

    fact.unpersist()
    summary = {"fact_rows": fact_rows, "carrier_share_pct": shares, "runs": runs}
    for name, items in runs.items():
        summary[f"{name}_median_wall_seconds"] = round(
            statistics.median(r["wall_seconds"] for r in items), 2
        )
    return summary


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--data-dir", type=Path, default=DEFAULT_DATA)
    p.add_argument("--out-dir", type=Path, default=DEFAULT_OUT)
    p.add_argument("--mode", choices=["reconcile", "skew", "all"], default="all")
    p.add_argument("--master", default="local[*]")
    p.add_argument("--driver-memory", default="8g")
    p.add_argument("--shuffle-partitions", type=int, default=16)
    p.add_argument(
        "--replicate",
        type=int,
        default=1,
        help="repeat EDI rows N times for the skew test",
    )
    p.add_argument("--repeat", type=int, default=3, help="timed runs per join strategy")
    p.add_argument("--warmups", type=int, default=1, help="untimed runs per strategy")
    p.add_argument(
        "--hold", action="store_true", help="keep the Spark UI open until Enter"
    )
    args = p.parse_args()

    if not (args.data_dir / "wms_package_scans.csv").exists():
        print(f"Missing input CSVs in {args.data_dir}", file=sys.stderr)
        return 2

    spark = build_spark(args)
    print(f"Spark {spark.version}  UI: {spark.sparkContext.uiWebUrl}")
    wms, edi = read_inputs(spark, args.data_dir)

    report: dict = {
        "spark_version": spark.version,
        "master": args.master,
        "driver_memory": args.driver_memory,
        "shuffle_partitions": args.shuffle_partitions,
        "adaptive_execution": False,
    }
    if args.mode in ("reconcile", "all"):
        report["reconcile"] = reconcile(spark, wms, edi)
        print(json.dumps(report["reconcile"], indent=2))
    if args.mode in ("skew", "all"):
        report["skew"] = skew_experiment(spark, edi, args)
        s = report["skew"]
        print(json.dumps({k: v for k, v in s.items() if k != "runs"}, indent=2))

    args.out_dir.mkdir(parents=True, exist_ok=True)
    out = args.out_dir / "spark_results.json"
    out.write_text(json.dumps(report, indent=2))
    print(f"Wrote {out}")

    if args.hold:
        input(
            f"Spark UI is live at {spark.sparkContext.uiWebUrl}. Press Enter to stop. "
        )
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
