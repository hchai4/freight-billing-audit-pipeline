# dbt stress test results (2026-11-25)

Steps to reproduce are in [dbt-stress-test-guide.md](dbt-stress-test-guide.md).

## Summary

- On 2M synthetic WMS rows and 2M EDI rows (4M total), a dbt full refresh took **54.88s**.
- With incremental staging, loading 10% new data cut the two staging models from 4.8s / 3.3s to 1.2s / 1.1s (about 70% to 75% lower, each measured once).
- The incremental run spent about 97% of its time in the two marts, which are still fully recomputed.
- SQL rules detecting 5 injected defect types: overall recall **95.9%**, precision **91.4%**. These come from a SQL script, not from dbt models or tests.

## Test environment

| Item | Value |
|---|---|
| Machine | Apple M4 Pro, 14 cores, 24 GB RAM |
| Docker | 14 CPUs, about 7.7 GiB RAM |
| Postgres | 16.15, single-node container, `shared_buffers=128MB`, `work_mem=4MB` |
| dbt | dbt-core 1.12.4, postgres adapter 1.11.0, 4 threads |
| Data | Hard mode, seed 42, dates 2026-01-26 to 2026-04-19 |
| Incremental method | `stg_wms_scans` and `stg_edi_invoices` use an id high-water mark with `delete+insert`. It was always on during the test; it was made off by default at merge time, enabled with `--vars '{incremental_staging: true}'` |

## Time and memory

| Run | Data size | Time | dbt peak memory | Postgres peak memory |
|---|---|---|---|---|
| First full load | 1.8M + 1.8M | 49.57s | 154.4 MiB | 618.7 MiB |
| Incremental | +0.2M + 0.2M | 42.90s | 146.1 MiB | 661.6 MiB |
| Full refresh (`--full-refresh`) | 2.0M + 2.0M | 54.88s | 146.8 MiB | 686.2 MiB |

Postgres memory is the maximum of `docker stats` samples taken every 2 seconds, so short peaks may be missed.

### Time per model (seconds)

| Model | First full load | Incremental | Full refresh |
|---|---|---|---|
| `fct_reconciliation_marts` | 38.0 | 29.7 | 42.5 |
| `fct_billing_anomalies` | 7.0 | 11.8 | 7.3 |
| `stg_wms_scans` | 4.3 | 1.2 | 4.8 |
| `stg_edi_invoices` | 2.8 | 1.1 | 3.3 |

All other view models took under 0.1s. Models run in parallel, so per-model times cannot be added up to get the total.

### Row count checks

- The incremental run inserted 200,000 WMS rows and 199,464 EDI rows.
- Final staging tables: `stg_wms_scans` 2,000,000 rows; `stg_edi_invoices` 1,994,397 rows, equal to the first load's 1,794,933 plus the incremental 199,464, and matching the full refresh. Row counts were checked; contents were not compared row by row.
- `fct_reconciliation_marts` has 2,000,000 rows; rate card, fuel week and zone all matched, and 1,871,149 rows have a carrier invoice.

## Read these numbers with care

- **Do not use total time to show the benefit of incremental.** Two more reruns with no new data after the incremental run took 42.42s and 43.43s, about the same as the incremental run (42.90s). The extra time of the full refresh is mostly in `fct_reconciliation_marts` (42.5s, against about 30s in the other 2M-row runs); the cause was not verified.
- Each run type was measured once. To quote total time, run the full refresh and the incremental run 3 times each and take the median.
- Incremental covers the staging layer only. The high-water mark misses late rows whose id is below the current maximum.
- `/tmp/dbt_full.log` and `/tmp/dbt_incr.log` were overwritten by later reruns with no new data. The first full load and incremental figures here come from `/tmp/run_results_full.json` and `/tmp/run_results_incr.json`.

## Defect detection (`data/stress_eval.sql`, all 2M rows)

Run after the three dbt runs. The script reads only the raw and label tables, and dbt writes only to `analytics_*`, so the order does not affect the results.

| Defect | Injected | Flagged | Caught | Recall | Precision |
|---|---|---|---|---|---|
| DUPLICATE_INVOICE | 60,070 | 54,052 | 54,050 | 90.0% | 100.0% |
| FUEL_TIER_JUMP | 15,705 | 32,753 | 15,255 | 97.1% | 46.6% |
| LATE_ARRIVAL | 39,905 | 38,415 | 38,415 | 96.3% | 100.0% |
| MISSING_KEY | 33,917 | 33,917 | 33,917 | 100.0% | 100.0% |
| TRUNCATED_FIELD | 44,397 | 44,397 | 44,397 | 100.0% | 100.0% |
| **Total** | 193,994 | 203,534 | 186,034 | **95.9%** | **91.4%** |

### Recall by variant

| Defect | Variant | Injected | Caught | Recall |
|---|---|---|---|---|
| DUPLICATE_INVOICE | exact | 38,751 | 34,818 | 89.9% |
| DUPLICATE_INVOICE | formatted | 21,319 | 19,232 | 90.2% |
| FUEL_TIER_JUMP | major | 7,659 | 7,659 | 100.0% |
| FUEL_TIER_JUMP | minor | 3,186 | 2,740 | 86.0% |
| FUEL_TIER_JUMP | one_tier | 4,860 | 4,856 | 99.9% |
| LATE_ARRIVAL | cross_month | 15,931 | 15,931 | 100.0% |
| LATE_ARRIVAL | days_late | 15,949 | 15,949 | 100.0% |
| LATE_ARRIVAL | hours_late | 8,025 | 6,535 | 81.4% |
| MISSING_KEY | blank | 16,925 | 16,925 | 100.0% |
| MISSING_KEY | placeholder | 6,788 | 6,788 | 100.0% |
| MISSING_KEY | sentinel | 10,204 | 10,204 | 100.0% |
| TRUNCATED_FIELD | cut | 31,013 | 31,013 | 100.0% |
| TRUNCATED_FIELD | padded | 13,384 | 13,384 | 100.0% |

### Decoy rows (legitimate but defect-like)

| Decoy | Rows | False positives |
|---|---|---|
| DECOY_GRACE_RATE | 16,987 | 16,987 |
| DECOY_SLOW_BATCH | 78,162 | 0 |
| DECOY_SPLIT_LINE | 36,804 | 2 |

Grace-period rates cannot be told apart at all today; this is the main reason fuel precision is low.

## Results from the dbt marts themselves (not usable for recall)

`fct_billing_anomalies` has 124,661 rows:

| Anomaly code | Rows |
|---|---|
| SLA_DELIVERY_FAILURE_REFUND | 109,195 |
| BASE_RATE_OVERCHARGE | 13,436 |
| DUPLICATE_BILLING_COLLISION | 2,030 |

These are business rules; their definitions differ from the injected defect labels.

## Decisions and follow-ups

- Step 7 of the guide (moving detection into dbt tests) is on hold: the same SQL would give the same numbers. Do it only if you need to claim that dbt detects the injected defects.
- Optional follow-ups: repeat the timing runs; make the marts incremental (`fct_reconciliation_marts` needs all of a package's invoice lines).

## Wording you can quote

> Stress-tested the pipeline on 4M synthetic WMS/EDI rows: dbt full refresh in 55s on single-node Postgres; incremental staging cut staging time by about 70% on a 10% delta. Rule-based SQL checks reached 95.9% recall and 91.4% precision on 5 injected defect types.
