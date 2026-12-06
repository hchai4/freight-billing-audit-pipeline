# RFC-001: Freight Billing Audit Pipeline

Status: Implemented (written after the build; describes the design as it is in `master`) · Version 1.0 · 2026-12-05

Measured numbers come from [DESIGN.md](../DESIGN.md) and [dbt-stress-test-results.md](dbt-stress-test-results.md). All data is synthetic.

## 1. Problem

Carriers overbill in ways that are hard to see one invoice at a time: inflated weights, wrong rate brackets, unauthorized fees, the same package billed twice through EDI and a portal PDF, and late "guaranteed" deliveries that should be refunded. Analysts check this by hand across three systems that do not share a format.

**Users:** freight-audit and logistics-finance analysts who file carrier disputes.

**Why it matters:** each finding is small, but recovery depends on catching it inside the carrier's dispute window and backing it with evidence the carrier accepts.

## 2. Goals and scope

**Goals**

- Compare three independent sources per package: what was shipped (WMS), what the contract allows (rate cards as dbt seeds), and what was billed (EDI + PDFs).
- Turn unstructured invoices into typed rows without sending PII to an external model.
- Attribute each recoverable dollar exactly once.
- Keep a human in the loop: the system drafts dispute letters; a person approves them.

**Outputs:** `analytics_marts.fct_reconciliation_marts` (one row per package, with anomaly codes and recoverable USD), `source_enterprise.audit_flagged_exceptions`, and dispute letters in the Streamlit UI.

**Out of scope**

- Filing disputes with carriers automatically.
- OCR for scanned PDFs (they fail closed).
- Carriers other than the UPS-style sample data; real customer data.
- Streaming or real-time ingestion (batch, daily).

## 3. Architecture

```mermaid
flowchart LR
  subgraph sources [Sources]
    WMS[WMS scans]
    EDI[EDI 210 invoices]
    PDF[Portal / email PDFs]
    SEEDS[Contract seeds]
  end
  subgraph ingest [Ingestion and privacy]
    PII[Local PII redaction]
    LLM[LLM extract, Pydantic schema]
    MATH[Printed total + Python math check]
  end
  subgraph wh [PostgreSQL + dbt]
    RAW[source_enterprise]
    DBT[staging → intermediate → marts]
  end
  subgraph act [Action]
    Z[Z-score flags]
    UI[Streamlit HITL + dispute letter]
  end
  WMS --> RAW
  EDI --> RAW
  PDF --> PII --> LLM --> MATH --> RAW
  SEEDS --> DBT
  RAW --> DBT --> Z --> UI
```

| Component | Role | Tech |
|---|---|---|
| Extraction service | PDF text → PII redaction → schema-bound extraction → math check | Python, pypdf, spaCy, instructor, OpenAI `gpt-4o-mini` |
| API | `POST /api/extract`, `POST /api/generate-dispute`, `GET /health` | FastAPI |
| Warehouse | Raw landing and dbt-built marts | PostgreSQL 16 |
| Transformations | Staging, three "reality" models, five audit gates | dbt-core (separate repo) |
| Orchestration | Daily DAG: seed → `dbt seed` → `dbt run` → `dbt test` → flag anomalies | Airflow |
| UI | Ingestion gate (Tab 1), audit and dispute workflow (Tab 2) | Streamlit |

External dependencies: OpenAI API (extraction and dispute drafting only). Everything else runs locally in Docker Compose.

### Request sequence: one PDF invoice

```mermaid
sequenceDiagram
  participant U as Analyst
  participant UI as Streamlit
  participant API as FastAPI
  participant M as OpenAI
  participant DB as Postgres
  U->>UI: Upload PDF
  UI->>API: POST /api/extract
  API->>API: Extract text, redact PII
  API->>M: Redacted text + schema
  M-->>API: CarrierInvoiceExtraction
  API->>API: Overlay printed totals, math check
  API-->>UI: Fields + verification report
  U->>UI: Save & Ingest
  UI->>DB: raw_portal_extracted_invoices
```

## 4. Data model and data flow

**Join key:** `tracking_id` across all sources.

| Entity (table) | Key columns | Source |
|---|---|---|
| Package scan (`raw_wms_package_scans`) | `package_id`, `tracking_id`, `actual_scale_weight`, dimensions, `origin_zip`, `dest_zip`, `service_level`, `scan_timestamp`, `dock_departure_timestamp` | WMS |
| EDI invoice line (`raw_edi_ups_invoices`) | `edi_record_id`, `tracking_id`, `carrier_invoice_id`, `billed_weight`, `base_rate`, `fuel_surcharge`, `total_billed_amount`, `delivery_timestamp` | EDI 210 |
| Portal invoice line (`raw_portal_extracted_invoices`) | `portal_record_id`, `tracking_id`, `invoice_number`, `billed_weight`, `base_charge`, `fuel_surcharge`, `grand_total` | LLM extraction |
| Accessorial charge (`raw_carrier_accessorial_charges`) | `accessorial_charge_id`, `tracking_id`, `accessorial_code`, `accessorial_amount` | EDI / portal |
| Contract terms (dbt seeds) | rate card, zone matrix, fuel index, service levels, accessorial tariff, contract terms | Version-controlled CSVs |
| Reconciliation row (`fct_reconciliation_marts`) | one row per package: expected vs billed weight and cost, `anomaly_codes`, recoverable USD | dbt |
| Flagged exception (`audit_flagged_exceptions`) | `tracking_id`, `z_score`, `anomaly_classification`, `dispute_status` | Anomaly detector |

**Flow:** raw tables → `stg_*` (type and rename; `stg_carrier_invoices` combines EDI and portal lines with `UNION ALL` so a double bill stays visible) → three intermediate models:

1. `int_package_physical_truth`: billable weight = max(scale weight, DIM weight with the contract divisor); zone from the warehouse ZIP pair.
2. `int_contract_expectations`: rate-card price for that independently derived zone and weight, never the invoice's claims.
3. `int_billed_charges`: the first-billed line is primary; later lines are duplicate exposure.

→ `fct_reconciliation_marts` applies five gates (weight inflation, base-rate overcharge, unauthorized fees, duplicate billing, SLA refund) → Z-score detector → UI.

The mart's grain is the WMS scan (`physical LEFT JOIN billed`), so a shipped package with no invoice yet shows as `AWAITING_INVOICE` instead of disappearing.

## 5. Core technical design

- **LLM as transcriber, not calculator.** The prompt and schema tell the model to copy amounts exactly. A regex then restores the printed total if the model "corrected" it, and Python checks `base + fuel + tax = total` within $0.01. The model never decides whether an invoice is wrong.
- **Schema enforcement.** `instructor` binds the call to the Pydantic model `CarrierInvoiceExtraction` and retries up to 3 times on invalid output.
- **Privacy.** Regex plus spaCy NER replace emails, phones, names and addresses with `[REDACTED_*]` before any external call.
- **Deterministic gates in SQL.** All money decisions live in dbt models and are covered by dbt tests. Gate precedence prevents double counting: the SLA refund supersedes weight and rate findings.
- **Statistical layer.** Grouped Z-score on dollar variance per carrier (flag if Z > 2.0), combined with dbt dispute eligibility.
- **Error handling.** Scanned PDFs fail closed. Airflow tasks retry twice, 2 minutes apart, and log an `ALERT` line on failure; `flag_anomalies` runs even if `dbt test` fails (`trigger_rule="all_done"`). The public demo hides exception text and rate-limits AI calls.
- **Quality gates.** App repo: required `lint-and-test` and `docker` checks on `master`. dbt repo: CI runs `seed`, `run`, `test` on a throwaway Postgres.

## 6. Project structure

```
freight-billing-audit-pipeline/          # this repo
├── app/app.py                # Streamlit UI
├── src/agent/                # extraction, schemas, math verifier, dispute letters
├── src/privacy/              # PII redaction
├── src/utils/                # PDF text extraction
├── src/db/                   # write extracted rows, read the mart
├── src/analytics/            # Z-score anomaly detector
├── src/api/                  # FastAPI
├── src/demo/                 # demo-mode usage limits
├── airflow/dags/             # billing_warehouse DAG
├── data/                     # sample and stress-test generators, SQL eval
├── docker/                   # Postgres schema bootstrap
└── tests/                    # offline tests + live model evals

freight-billing-audit-pipeline-dbt/      # sibling repo
├── models/staging/           # stg_* per source
├── models/intermediate/      # physical, contract, billed realities
├── models/marts/             # reconciliation mart, anomalies
├── seeds/                    # contract terms as CSV
└── tests/                    # singular dbt tests
```

## 7. Key decisions and alternatives

| Decision | Alternatives considered | Why this one |
|---|---|---|
| PostgreSQL + dbt for reconciliation | Pandas in the app; a document store | The audit is joins and aggregates over typed rows; SQL is testable and reviewable. 4M rows rebuild in 55s on one node |
| Contracts as dbt seeds | Ingest tariffs as a feed | A tariff is a legal document; version control gives history and review |
| LLM only for extraction; Python for arithmetic | Let the model judge the invoice | Verdicts must be reproducible and testable offline |
| `gpt-4o-mini` | `gpt-4o` | Same accuracy on the samples at about 1/17 the cost; 0.47s slower p50 (see DESIGN.md) |
| Plain Python pipeline, Airflow for batch | An agent framework (e.g. LangGraph) | The flow is fixed and linear; no routing decisions need a model |
| Human approves every dispute | Auto-send | Disputes go to a counterparty; a wrong claim costs trust |
| Incremental staging off by default | Always incremental | Sample data reuses ids on reload, so the watermark would keep stale rows |
| Separate dbt repo | Monorepo | Kept for history; costs a cross-repo checkout in CI and Airflow |

## 8. Risks, open questions, success metrics

**Risks**

- Extraction accuracy on real, messy invoices is unmeasured (only 5 synthetic samples).
- A self-consistent but mistranscribed amount passes the math check.
- The marts rebuild fully, so runtime grows with history.
- Grace-period rates look like fuel-tier jumps (fuel precision 46.6%).
- dbt repo has no branch protection, and 3 known dbt test failures only warn.

**Open questions**

- Should the marts become incremental? Duplicate detection needs a package's full billing history.
- Should the SQL defect checks become dbt tests?
- What should catch late-arriving rows with old ids?

**Success metrics**

| Metric | Current (synthetic) |
|---|---|
| Defect recall / precision (5 injected types, 4M rows) | 95.9% / 91.4% |
| Full refresh time, 4M rows, single node | 54.88s |
| Extraction field accuracy (5 samples × 5 runs) | 25/25 |
| Extraction latency p50 / p95 (`gpt-4o-mini`) | 1.34s / 1.91s |
| Extraction cost per 1,000 invoices | $0.14 |
| Broken rule blocked by CI (drill, PR #12) | Yes |

Not yet measured: dollars recovered, analyst time saved, dispute acceptance rate.
