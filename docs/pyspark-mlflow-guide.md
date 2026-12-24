# PySpark branch + MLflow: step-by-step guide

Goal: run a real PySpark batch job on the existing 4M-row WMS/EDI stress data, compare a sort-merge join against a broadcast join under data skew using the Spark UI, then log the project's measured results in MLflow. It stays inside this repository: new code lives in `spark/`, on a branch.

Budget: about 5 hours (setup 1h, Spark job 2h, Spark UI reading 1h, MLflow 1h).

What is already in your working tree (untracked, ready to use):

| File | Purpose |
|---|---|
| `spark/spark_reconciliation.py` | Part 1: reconcile EDI lines against WMS scans. Part 2: the skew experiment (sort-merge vs broadcast). |
| `spark/log_metrics_mlflow.py` | Logs the measured detection, extraction and Spark results to MLflow. |
| `spark/requirements.txt` | `pyspark` and `mlflow` pins, kept out of the app's `requirements.txt` and CI. |
| `.gitignore` | Ignores `mlflow.db`, `mlruns/`, `spark-warehouse/`. |

## One thing to know first

**Your data has no skew.** All 2,000,000 WMS rows are `UPS`, and the EDI file has no carrier column. So the script relabels EDI lines with a synthetic carrier (UPS 60%, FEDEX 20%, DHL 12%, USPS 8%) and joins them to a 4-row carrier-terms table. This is an experiment device, not an audit result. Say so when you talk about it.

## Step 0: Java (the usual blocker)

Spark needs a Java runtime. On this Mac the default `java` is an Intel (x86) build and fails:

```text
Bad CPU type in executable
```

You already have an Apple Silicon JDK from Homebrew (OpenJDK 22). **I rehearsed this guide on that JDK and it works.** Spark 4 officially supports Java 17 and 21, so installing 21 is the safer long-term choice but optional.

Option A, use what you have (tested):

```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home
```

Option B, install the officially supported version:

```bash
brew install openjdk@21
```

```bash
export JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"
```

Either way, check it:

```bash
"$JAVA_HOME/bin/java" -version
```

It should print an `openjdk version` line without an error. Add the `export` line to `~/.zshrc` if you want it in every terminal.

Local mode needs no Docker. Docker Desktop is not running right now and you do not need it.

> Databricks Free Edition: I did not test it, and this guide does not cover it. Local mode is the path that gives you the full Spark UI.

## Step 1: Create the branch

```bash
cd ~/Desktop/DBTProject/freight-billing-audit-pipeline
```

```bash
git switch master && git pull --ff-only
```

```bash
git switch -c feat/pyspark-reconciliation
```

The untracked `spark/` files come with you. Do not use `git add .`: `docs/` holds private notes.

## Step 2: Separate Python environment

Keep Spark out of the app's `venv/`:

```bash
python3.12 -m venv .venv
```

```bash
source .venv/bin/activate
```

```bash
pip install -r spark/requirements.txt
```

The PySpark download is about 455 MB, and pip then builds it from source, so expect several minutes (it took me well over 10 with no output).

```bash
python -c "import pyspark; print(pyspark.__version__)"
```

Expect `4.1.4`.

## Step 3: Smoke test on a small slice

Run on 300,000 rows first so mistakes cost seconds, not minutes:

```bash
mkdir -p data/stress_output/spark_smoke
```

```bash
head -n 300001 data/stress_output/dbt/wms_package_scans.csv > data/stress_output/spark_smoke/wms_package_scans.csv
```

```bash
head -n 300001 data/stress_output/dbt/ups_edi_invoices.csv > data/stress_output/spark_smoke/ups_edi_invoices.csv
```

```bash
python spark/spark_reconciliation.py --data-dir data/stress_output/spark_smoke --out-dir data/stress_output/spark_smoke --repeat 1
```

Expect the Spark version and UI address, a `reconcile` JSON block, a skew JSON block, and `Wrote .../spark_results.json`.

## Step 4: Full run on 4M rows

First the reconciliation on the full data (2M WMS + 2M EDI rows):

```bash
python spark/spark_reconciliation.py --mode reconcile
```

Then the skew experiment. **Use `--replicate 25`**: on the 2M EDI rows alone both joins finish in a fraction of a second (0.3s vs 0.1s in my rehearsal), too fast to see in the UI. Repeating the EDI rows 25 times gives 50M join rows, where the gap is clear:

```bash
python spark/spark_reconciliation.py --mode skew --replicate 25 --hold
```

This took about 45 seconds end to end on the rehearsal. `--hold` keeps the Spark UI alive after the job ends; without it the UI disappears when the script exits. The script prints a UI address with your machine's IP; use <http://localhost:4040> instead (4041 if 4040 is taken).

What the script does in the skew part:

- Adaptive query execution is **off** and the automatic broadcast threshold is **off**, so Spark does exactly what the hint says. Otherwise Spark may rewrite the join and hide the comparison.
- It caches the relabelled EDI table first, so file reading is not part of the comparison.
- It runs one untimed warm-up per strategy, then 3 timed runs each, alternating sort-merge and broadcast.
- The join writes to a `noop` sink, so you time the join and not disk output.
- It keeps only the two columns the join needs (`edi_record_id`, `base_rate`) in the cached table.

## Step 5: Read the Spark UI (the part to do by hand)

With the process still holding, open the UI address.

**Jobs tab.** Each job has a description such as `skew-join:sort_merge:1` and `skew-join:broadcast:1`. Compare durations.

**Stages tab.** Open one `sort_merge` stage and one `broadcast` stage. Note the columns **Shuffle Read** and **Shuffle Write** for each.

**Stage detail, Summary Metrics for tasks.** For the sort-merge stage that reads the shuffle, compare **Median** and **Max** for *Duration* and *Shuffle Read Size / Records*. With 60% of rows on one key, one task gets roughly 60% of the records and runs far longer than the median. That gap is the skew.

**SQL / DataFrame tab.** Open both queries. The sort-merge plan shows `SortMergeJoin` with an `Exchange` (shuffle) under it on the big side; the broadcast plan shows `BroadcastHashJoin` and a `BroadcastExchange` on the small side only.

Screenshots to take: the Jobs list, one stage's task summary for each strategy, and the two query plans.

The script also saves the same numbers to `data/stress_output/spark/spark_results.json` (median wall time, shuffle read and write MB, per-stage median and max task time and records), so you can quote exact figures.

Two things that will confuse you if nobody warns you:

- **The task "Median" is 0.** There are only 4 distinct carriers but 16 shuffle partitions, so most reduce tasks receive no rows. Look at **Max**, and at how many records it read.
- **The biggest task holds about 68% of the rows, not 60%.** Partitions are `hash(carrier) mod 16`, so the UPS rows share a reduce task with another carrier. Both facts are normal; they come from having very few distinct keys.

**My rehearsal, for comparison** (Apple M4 Pro, 15 cores, local mode, Spark 4.1.4 on Homebrew OpenJDK 22, `--replicate 25`, so 50,000,000 join rows; 3 timed runs after 1 warm-up; one session only):

| | Sort-merge | Broadcast |
|---|---|---|
| Wall time per run (s) | 7.11, 6.93, 6.94 (median 6.94) | 1.78, 1.68, 1.65 (median 1.68) |
| Shuffle read / write | 57.8 MB / 57.8 MB | 0 / 0 |
| Slowest task | 6.5 s, 34.0M records | no shuffle stage |
| Median task (in the shuffle-read stage) | 2 ms, 0 records | no shuffle stage |

So on this machine the broadcast join was about 4× faster, and the sort-merge run was dominated by a single reduce task. Your numbers will differ a little; if they point the opposite way, check that you did not enable adaptive execution (the script turns it off). The shuffle sizes are small because only two narrow columns are shuffled; the cost shown here is mostly the one overloaded task.

Reconciliation on the full data (same run, 3.4 s wall time, a simple screen, not the 95.9% detector):

| Count | Rows |
|---|---|
| EDI invoice lines | 1,994,397 |
| Matched to a WMS scan | 1,955,715 |
| Unmatched | 38,682 |
| Lines sharing a tracking id with another line | 186,264 |
| Billed above expected cost by more than $0.01 | 13,288 ($9,464.91) |

The overbilled count is a plain `billed - expected_cost > 0.01` check. It includes legitimate look-alike rows, so do not compare it with the injected-defect counts.

My own run (`--replicate 25`, 50,000,000 join rows, 2026-12-16, from `spark_results.json`):

| | Sort-merge | Broadcast |
|---|---|---|
| Median wall time (s) | 7.25 (runs: 7.79, 7.25, 6.32) | 1.85 (runs: 1.67, 1.91, 1.85) |
| Shuffle read (MB) | 57.8 | 0 |
| Shuffle write (MB) | 57.8 | 0 |
| Slowest task (s) and its records | 5.9 s, 34.0M records (last timed run) | no shuffle stage |

## Step 6: What you can and cannot claim

Can say:

- You ran a PySpark batch job on the project's 4M-row synthetic data in local mode, and compared sort-merge and broadcast joins on a deliberately skewed key (the 2M EDI rows repeated 25 times, 50M join rows), reading shuffle size and task-time spread from the Spark UI.
- You can explain why the broadcast version avoids the shuffle and the slow task.

Cannot say:

- That this is a cluster result: it is one machine, one JVM, local mode.
- That UPS dominance is real: the carrier column is synthetic.
- That broadcast is always better: it only works when one side is small. Spark's adaptive execution can also convert or split skewed joins automatically; this run turned it off to isolate the effect.

## Step 7: MLflow

MLflow is already installed by step 2. Log the measured results:

```bash
python spark/log_metrics_mlflow.py
```

Then open the UI:

```bash
mlflow ui --backend-store-uri sqlite:///mlflow.db
```

Go to <http://127.0.0.1:5000>, experiment `freight-billing-audit`. You should see these runs:

| Run | Metrics | Source |
|---|---|---|
| `sql-rules-hard-4M` | overall recall 95.9%, precision 91.4%; per defect type | `docs/dbt-stress-test-results.md` |
| `pandas-blind-hard-4M` | recall 95.9%, precision 90.8%; audit seconds | `data/stress_output/hard/audit_blind.json` |
| `extraction-gpt-4o-mini`, `extraction-gpt-4o` | p50/p95 latency, cost per 1,000 invoices, field accuracy | `DESIGN.md` |
| `spark-join-sort_merge`, `spark-join-broadcast` | median wall time, shuffle MB | `spark_results.json` |

I ran the logger in a scratch environment and read back all six runs with the expected values; I did not open the MLflow web UI itself.

The 91.4% and 90.8% precision figures are two different detectors on the same data (the SQL rules and the pandas blind detector); both runs are tagged so you can tell them apart.

Try one comparison: select the two extraction runs and click **Compare**.

## Step 8: Commit and open a PR

```bash
git status -s
```

Check that only these show up from your work: `.gitignore`, `spark/…`, and `docs/pyspark-mlflow-guide.md`. Add them by name:

```bash
git add .gitignore spark docs/pyspark-mlflow-guide.md
```

```bash
git commit -m "Add PySpark reconciliation and join-skew experiment, plus MLflow logging"
```

```bash
git push -u origin feat/pyspark-reconciliation
```

CI lints only `src`, `app` and `tests`, so `spark/` is not checked by it. Format it yourself if you want it clean:

```bash
black spark
```

Fill in the results table from step 5 in the PR description or in `DESIGN.md` before merging, with the exact numbers from `spark_results.json`.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Bad CPU type in executable` | Wrong Java. Redo step 0 and check `echo $JAVA_HOME`. |
| `JAVA_HOME is not set` / `Java gateway process exited` | Export `JAVA_HOME` in the same terminal you run Python from. |
| `PYTHON_VERSION_MISMATCH` | Spark started a different Python than the one running the script. The script now pins `PYSPARK_PYTHON` itself; if you still see it, `export PYSPARK_PYTHON=$(which python)` in the activated venv. |
| `Unsupported class file major version` | Java version mismatch; use JDK 17 or 21. |
| `OutOfMemoryError` | Raise memory: `--driver-memory 12g`. This Mac has 24 GB. |
| UI is gone after the run | You forgot `--hold`. |
| `Address already in use` for 4040 | Another Spark app is running. Spark picks 4041; use the address the script prints. |
| `pip` seems stuck | The PySpark package is 455 MB. Wait, or retry on a faster network. |
| Wall times similar for both strategies | Data too small. Use `--replicate 25` (or higher). |
| MLflow shows no Spark runs | Run the Spark job first so `spark_results.json` exists, then rerun the logger. |
