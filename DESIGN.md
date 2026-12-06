# DESIGN

Measured 2026-11-25 to 2026-11-30. All data is synthetic.

## Architecture trade-offs

Stress-test setup: 2M WMS rows and 2M EDI rows; Apple M4 Pro, single-node Postgres 16.15 (default config), dbt-core 1.12.4, 4 threads. Every timing is a single run.

| Decision | Gain | Cost / limit | Measured |
|---|---|---|---|
| Reconcile in dbt + Postgres; both marts rebuild as full tables | Logic is testable SQL; results do not depend on prior state | Incremental loads still spend most of their time in the marts | Full refresh of 4M rows: 54.88s; dbt peak memory about 147 MiB, Postgres 686 MiB. Incremental run: 42.90s, of which `fct_reconciliation_marts` took 29.7s |
| Incremental staging (id high-water mark, `delete+insert`), **off by default** | Staging models skip already-loaded rows | Misses late rows whose id is below the current max; if a source is rebuilt with the same ids, stale rows are kept silently (reproduced) | On a 10% delta the two staging models went from 4.8s / 3.3s to 1.2s / 1.1s. No total-runtime gain can be claimed: no-op reruns also took 42.4s and 43.4s |
| Detect defects with deterministic SQL rules; thresholds and ID shapes are learned from the data | Explainable, never reads labels, no model cost | Legitimate grace-period rates cannot be told apart from fuel tier jumps; the script is separate from dbt models and tests | 5 defect types: recall 95.9%, precision 91.4%. Fuel precision 46.6%: all 16,987 grace-rate decoys were flagged |
| The LLM only extracts fields; Python checks the amounts (tolerance $0.01) | Arithmetic verdicts are reproducible and pinned by offline tests | Checks only that line items add up to the total; a self-consistent but mistranscribed amount passes | Drill raising the tolerance to $100: 2 of 66 offline tests failed |
| App repo `master` requires the `lint-and-test` and `docker` checks (no bypass) | A PR that breaks a tested rule cannot pass the gate | Only rules covered by tests are protected; `live` model evals do not run in CI | PR #12: after the break `lint-and-test` failed (job 56s) and `docker` passed; after the revert both passed (59s / 89s); PR closed unmerged |
| dbt repo CI runs `seed`, `run`, `test` on a throwaway Postgres | Every PR proves the models build and tests pass | 3 known-failing tests only warn; this repo has no branch protection, so a red run does not block merging; sample-data scale only | `master` run about 60s: 11 models built, 161 tests passed, 3 known failures |
| Public demo reads a static CSV snapshot | Demo needs no database and is isolated from `master` (deployed from its own branch) | Data does not refresh with the pipeline | Not measured |

## Small vs large model: cost and latency

Task: this repo's invoice extraction (`InvoiceExtractionAgent`, `temperature=0`). 5 synthetic samples (3 one-line texts, 2 PDFs) × 5 reps = 25 runs per model, alternating models, warm-up excluded. Run on 2026-11-30 from a dev machine directly against the OpenAI API.

| Metric | `gpt-4o-mini` (2024-07-18) | `gpt-4o` (2024-08-06) | 4o ÷ mini |
|---|---|---|---|
| Latency p50 | 1.34s | **0.87s** | 0.65× |
| Latency p95 | 1.91s | **1.23s** | 0.65× |
| Latency range | 1.16–2.68s | 0.69–1.35s | — |
| Mean input / output tokens | 618.6 / 78.2 | 618.6 / 78.2 | 1× |
| Price (USD per 1M tokens, input / output) | 0.15 / 0.60 | 2.50 / 10.00 | 16.7× |
| Cost per 1,000 invoices (from measured tokens) | **$0.14** | $2.33 | 16.7× |
| All fields correct (tracking id, weight, total) | 25/25 | 25/25 | — |
| Verification verdict as expected | 25/25 | 25/25 | — |
| Failed requests / retries | 0 / 0 | 0 / 0 | — |

**Choice: keep `gpt-4o-mini` as the default.** On these samples accuracy was identical and mini costs about 1/17 as much; the price is about 0.47s more p50 latency, acceptable in a human-review workflow. Revisit 4o if interactive latency becomes the bottleneck.

Limits: few, simple samples, so this says nothing about accuracy on real invoices; latency comes from one time window and one network location; only model request time is counted, not PDF parsing or PII masking; cost uses [OpenAI's standard-tier prices](https://developers.openai.com/api/docs/pricing) with no cache hits and was not checked against the bill.
