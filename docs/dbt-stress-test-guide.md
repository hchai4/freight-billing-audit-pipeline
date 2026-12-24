# dbt stress test: manual guide

Goal: using 4M rows of synthetic data, time dbt full and incremental runs, then detect the 5 injected defect types with SQL and compute recall.

Already prepared (no need to redo):

| Item | State |
|---|---|
| Postgres for the stress test | Container `stress-postgres`, port **5433**, database `logistics_db`, password `postgres`, volume `stress_pgdata`. Fully isolated from the project's real database (5432). |
| Data | `data/stress_output/dbt/`: hard mode, dates from 2026-01-26 to 2026-04-19, inside the validity period of the contract seeds. |
| Loaded | The first 90% of each table (1,800,000 rows each). The remaining 10% is kept for the incremental run. |
| Labels | `stress_eval.defect_labels` (labels for all 2M rows). |
| dbt repo | Incremental staging is merged into `master` and off by default (see step 3). |

Short names for the two directories:

- `AUDIT` = `~/Desktop/DBTProject/freight-billing-audit-pipeline`
- `DBT`   = `~/Desktop/DBTProject/freight-billing-audit-pipeline-dbt`

---

## 0. Three things to know first

1. **Incremental is off by default.** By default the staging layer is made of views and the marts are tables. During the stress test, turn the flag on for every `dbt run` (step 3), including the first full load.
2. **The `DBT/.venv/bin/dbt` launcher points to an old path and fails when run directly.** Always use `python -m dbt.cli.main` in place of `dbt`.
3. **dbt's own audit results cannot be used to compute recall.** The anomalies in the marts follow a different set of business rules whose definitions differ from the injected defect labels, and the generator's fuel rate table also differs from the seeds. Compute recall only with the SQL in step 6. Measured results are in [dbt-stress-test-results.md](dbt-stress-test-results.md).

---

## 1. Set environment variables in every terminal

```bash
cd ~/Desktop/DBTProject/freight-billing-audit-pipeline-dbt
export POSTGRES_HOST=localhost POSTGRES_PORT=5433
alias dbt='.venv/bin/python -m dbt.cli.main'
dbt debug        # should show All checks passed
```

`POSTGRES_PORT=5433` is the key setting: dbt's `profiles.yml` already reads this variable, so once it is set dbt connects only to the stress database and never touches real data.

dbt writes to the schemas `analytics_staging`, `analytics_intermediate`, `analytics_marts` and `analytics_contract`, all in the stress database.

## 2. Load the contract seeds (once)

```bash
dbt seed
```

## 3. Turn on incremental staging

Incremental mode for the two large tables (`stg_wms_scans`, `stg_edi_invoices`) is already written and off by default. For the stress test, add this to the command:

```bash
--vars '{incremental_staging: true}'
```

It works as a high-water mark: `package_id` and `edi_record_id` are zero-padded and increasing, so new rows are the ones whose id is greater than the current maximum.

It is off by default because the local sample data drops and recreates tables with the same ids, so with incremental on, new data would be skipped silently. **Do not turn this flag on for the real database (5432).** If one run omits the flag, both models turn back into views, and the next run with the flag does a full rebuild; do not record that run's time as an incremental one.

Limits to know:

- This makes only the **staging layer** incremental. The downstream `int_*` models are views and `fct_*` are tables, still fully recomputed each run, so the total time of an incremental run does not drop much. Record that finding honestly; it is useful in itself.
- Making the marts incremental too would mean changing `fct_reconciliation_marts.sql` (432 lines). Duplicate billing needs all of a package's historical invoice lines, so it cannot be computed from new rows only. Decide on this after the first round of measurements.
- The high-water mark misses late rows with old ids. This is exactly what the generator's LATE_ARRIVAL defect tests, and you can state it as a known limit on a resume.

## 4. Full run: record time and memory

Terminal A (runs dbt):

```bash
cd $DBT   # as above, remember the export and alias
/usr/bin/time -l .venv/bin/python -m dbt.cli.main run --vars '{incremental_staging: true}' 2>&1 | tee /tmp/dbt_full.log
cp target/run_results.json /tmp/run_results_full.json
```

Terminal B (samples Postgres memory and CPU at the same time):

```bash
while true; do docker stats --no-stream --format '{{.MemUsage}}  {{.CPUPerc}}' stress-postgres; sleep 2; done
```

Record these:

- Total time: `Finished running ... in ...` at the end of `/tmp/dbt_full.log`.
- Peak memory of the dbt process: `maximum resident set size` in the `time -l` output (in bytes).
- Peak Postgres memory: the largest MemUsage in terminal B.
- Time per model:

```bash
.venv/bin/python - <<'EOF'
import json
r = json.load(open("/tmp/run_results_full.json"))
for x in sorted(r["results"], key=lambda x: -x["execution_time"]):
    print(f'{x["execution_time"]:8.1f}s  {x["unique_id"]}')
print("elapsed", round(r["elapsed_time"], 1))
EOF
```

Note: use `dbt run`, not `dbt build`. `build` runs the source tests first; the hard dataset has empty tracking_ids, so the tests fail and the downstream models are skipped.

## 5. Incremental run: record time

Load the remaining 10% (200,000 rows each):

```bash
cd ~/Desktop/DBTProject/freight-billing-audit-pipeline
./venv/bin/python -m data.stress_load --phase delta
```

Then in dbt:

```bash
/usr/bin/time -l .venv/bin/python -m dbt.cli.main run --vars '{incremental_staging: true}' 2>&1 | tee /tmp/dbt_incr.log
cp target/run_results.json /tmp/run_results_incr.json
```

For a fair comparison, run one more full rebuild on the **same 2M rows**:

```bash
/usr/bin/time -l .venv/bin/python -m dbt.cli.main run --full-refresh --vars '{incremental_staging: true}' 2>&1 | tee /tmp/dbt_full2.log
```

Fill in the results like this:

| Run | Data size | Time | dbt peak memory | Postgres peak memory |
|---|---|---|---|---|
| First full load | 1.8M + 1.8M | | | |
| Incremental | +0.2M + 0.2M | | | |
| Full refresh | 2.0M + 2.0M | | | |

For the incremental run, look at two things together: staging time (should drop clearly) and total time (the marts are still fully recomputed, so it may not drop much).

## 6. Detect defects with SQL and compute recall

```bash
cd ~/Desktop/DBTProject/freight-billing-audit-pipeline
docker exec -i stress-postgres psql -U postgres -d logistics_db < data/stress_eval.sql
```

This script translates the blind detector's 5 rules into SQL. The rules are all learned from the data (ID shapes, monthly fuel rates, lateness threshold) and do not read the labels. Only the last three queries compare against the labels; they print recall and precision per defect type, recall per variant, and false positives on decoy rows. The whole script took about 23 seconds for me. You can run it once before and once after step 5 and compare.

My results on the initial load (1.8M rows each); yours should match:

| Defect | Injected | Recall | Precision |
|---|---|---|---|
| DUPLICATE_INVOICE | 53,982 | 90.1% | 100.0% |
| FUEL_TIER_JUMP | 14,066 | 97.2% | 46.4% |
| LATE_ARRIVAL | 35,889 | 96.3% | 100.0% |
| MISSING_KEY | 30,559 | 100.0% | 100.0% |
| TRUNCATED_FIELD | 39,916 | 100.0% | 100.0% |

By variant, the weak spots are: small fuel drift 86.2%, borderline lateness of 22 to 48 hours 81.4%, and duplicate rows that carry a second defect. Fuel precision is low because all the grace-period decoy rows at the start of each month (15,355 rows) are flagged as defects.

After loading the remaining 10%, run it again; the denominators update to the labels for all 2M rows.

## 7. Optional: move detection into dbt

The SQL in step 6 reads the raw tables directly. If you also want to be able to say that dbt catches the defects, turn each rule into a singular test under `tests/` or a file under `analyses/`. Hold off until you have the numbers from steps 4 to 6.

## 8. Cleanup

```bash
docker stop stress-postgres                                  # pause, data is kept
docker start stress-postgres                                 # resume
docker rm -f stress-postgres && docker volume rm stress_pgdata   # delete completely
```

The data in `data/stress_output/` is about 1.6 GB and ignored by `.gitignore`. Delete it when you no longer need it.

---

## How to quote these numbers in a resume or post

- Quote only numbers you measured yourself, and state the data size, that the data is synthetic, which figures are dbt timings and which are SQL detection.
- Phrase recall as "rule-based SQL detection reached X% recall and Y% precision on 4M rows of synthetic data with variants, stacked defects and decoys". Do not present it as product accuracy.
- Postgres ran in a single-node Docker container with default settings. If you tuned `work_mem` or other parameters, say so in the results.
