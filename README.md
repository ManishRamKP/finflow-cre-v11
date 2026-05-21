# Credit Recommendation Engine (CRE) — v11

A Flask microservice that computes a **credit recommendation score** for invoice financing transactions. It analyses GST transaction graphs, repayment history, and invoice patterns to produce a scored verdict with human-readable highlights and observations.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Configuration](#configuration)
- [Running Locally](#running-locally)
- [Docker Deployment](#docker-deployment)
- [Kubernetes Deployment](#kubernetes-deployment)
- [API Reference](#api-reference)
- [Scoring Model](#scoring-model)

---

## Overview

The CRE evaluates a borrower–trader pair by pulling data from:

- **RedisGraph** — GST transaction graph (invoice history, compliance scores, recency)
- **PostgreSQL** — Disbursement and repayment history
- **AWS Athena / GCP BigQuery** — Supplementary analytical queries
- **AWS S3 / GCP Cloud Storage** — Audit log storage

Two variants are provided:

| File | Cloud | Data Layer |
|---|---|---|
| `feedbackloop.py` | AWS | Athena + S3 |
| `feedbackloop_gcp.py` | GCP | BigQuery + GCS |

---

## Architecture

```
Client Request (POST /compute_credit_score)
        │
        ▼
  Flask API  (:8115)
        │
        ├── RedisGraph   ──►  GST invoice graph, compliance scores
        ├── PostgreSQL   ──►  Disbursement & repayment history
        └── Cloud Storage ──► Audit log upload (S3 or GCS)
```

---

## Prerequisites

- Python 3.8+
- Docker (for containerised deployment)
- kubectl (for Kubernetes deployment)
- A running **RedisGraph** instance
- A **PostgreSQL** database with the `cbapisv1`/`cbapisv2` schema
- Cloud credentials: AWS IAM keys (AWS variant) or a GCP service account JSON (GCP variant)

---

## Configuration

The service is configured via JSON files. **The real config files must never be committed.**
Template files are provided — copy and fill them from your secrets manager.

### Step 1 — Copy the templates

```bash
cp config.json        config.local.json        # fill with real AWS values
cp config_gcp.json    config_gcp.local.json    # fill with real GCP values
```

Both `config.json` and `config_gcp.json` are in `.gitignore` and will not be committed.

### Step 2 — Set Redis credentials via environment variables

```bash
export REDIS_HOST=your-redis-host-or-ip
export REDIS_PASSWORD=your-redis-password
```

### config.json fields (AWS variant)

| Field | Description |
|---|---|
| `aws.aws_access_key_id` | IAM access key |
| `aws.aws_secret_access_key` | IAM secret key |
| `aws.region_name` | AWS region (e.g. `ap-south-1`) |
| `aws.bucket_name` | S3 bucket for Athena output |
| `postgres.*` | PostgreSQL connection details |

### config_gcp.json fields (GCP variant)

| Field | Description |
|---|---|
| `gcp.project_id` | GCP project ID |
| `gcp.bucket_name` | GCS bucket for audit logs |
| `gcp.credentials` | Full service account JSON object |
| `postgres.*` | PostgreSQL connection details |

### config_weights.json

Controls scoring weights — safe to commit as-is (no credentials).

---

## Running Locally

```bash
# 1. Clone the repo
git clone https://github.com/your-org/cre-v11.git && cd cre-v11

# 2. Set up a virtual environment
python -m venv venv && source venv/bin/activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Add your config (from secrets manager — do NOT commit)
cp config_gcp.json config_gcp.local.json
# Edit config_gcp.local.json with real values, then rename:
mv config_gcp.local.json config_gcp.json

# 5. Set Redis env vars
export REDIS_HOST=your-redis-host
export REDIS_PASSWORD=your-redis-password

# 6. Run
python feedbackloop_gcp.py       # GCP variant
# or
python feedbackloop.py           # AWS variant
```

Service will be available at `http://localhost:8115`.

---

## Docker Deployment

```bash
# Build image
docker build -t cre-v11 .

# Tag for GCP Artifact Registry
docker tag cre-v11 YOUR_GCP_REGION-docker.pkg.dev/YOUR_GCP_PROJECT_ID/YOUR_REPO/cre-v11

# Push
docker push YOUR_GCP_REGION-docker.pkg.dev/YOUR_GCP_PROJECT_ID/YOUR_REPO/cre-v11
```

On Windows, `deployment_build.bat` automates the build-tag-push steps after you update the registry path inside it.

> **Note:** The Dockerfile copies `config_gcp.json` into the image. In production, inject credentials at runtime via environment variables or a secrets manager instead of baking them into the image.

---

## Kubernetes Deployment

Update the image URI in `deployment_prod.yaml` then apply:

```bash
kubectl apply -f deployment_prod.yaml
kubectl apply -f service_prod.yaml
```

| Setting | Value |
|---|---|
| Namespace | `profintech-cre-v11-prod` |
| Service type | `ClusterIP` |
| Port | `8115` |

---

## API Reference

### `POST /compute_credit_score`

**Request body**

```json
{
  "invoice_data": {
    "borrower_gst": "27XXXXXXXXXXXXX",
    "trader_gst":   "29XXXXXXXXXXXXX",
    "current_invoice_amount": 500000
  },
  "additional_metrics": {
    "grn_present": true,
    "e_invoice_present": true,
    "e_way_bill_present": false,
    "trader_partner_confirmation": false
  },
  "debug": false
}
```

**Success response (200)**

```json
{
  "base_score": 62.5,
  "credit_score": 71.0,
  "request_id": "uuid-here",
  "request_dttm": "2024-01-15 10:30:00",
  "expiry_dttm":  "2024-01-17 10:30:00",
  "highlights":   ["Regular transactions indicate a robust business relationship."],
  "observations": ["The company is relatively new."],
  "final_verdict": "This transaction appears strongly favorable."
}
```

Pass `"debug": true` to include per-metric contribution percentages in the response.

**Common error responses (400)**

| Condition | Message |
|---|---|
| Missing GST fields | Validation error list |
| Borrower at finance request limit | Max limit reached |
| Invoice exceeds 30% of turnover | Allowable limit exceeded |
| Compliance score < 7 | Low compliance score |
| Recent invoice older than 45 days | Invoice too old |

---

## Scoring Model

Weights are configured in `config_weights.json`.

### Base weights

| Metric | Weight | Description |
|---|---|---|
| `recency_score` | 0.25 | Invoice activity across last 12 months (4 × 3-month buckets) |
| `operational_vintage` | 0.25 | Business age in months, scaled 0–100 |
| `current_invoice_amount` | 0.20 | Invoice size vs. historical average (capped ±20) |
| `invoice_frequency` | 0.18 | Number of invoices between this borrower–trader pair |
| `invoice_to_cash_flow` | 0.10 | EMA of invoice-to-cashflow ratio |
| `borrower_tax_compliance_score` | 0.01 | GST compliance (0–10 scale) |
| `trader_tax_compliance_score` | 0.01 | GST compliance (0–10 scale) |

### Additional document boost (up to +25%)

When supporting documents are present (GRN, e-invoice, e-way bill, trader confirmation), an additional score enhancement of up to 25% of the base score is applied.

### Repayment history adjustments

| Condition | Effect |
|---|---|
| 1 consecutive on-time repayment | +5% boost |
| 2 consecutive on-time repayments | +10% boost |
| 3+ consecutive on-time repayments | +15% boost |
| Delay 1–7 days (past 3-day grace) | −20% penalty |
| Delay 8–14 days | −40% penalty |
| Delay 15–21 days | −50% penalty |
| Delay > 21 days | Score set to 0 |

---

## Security Notes

- Never commit `config.json` or `config_gcp.json` with real credentials — both are in `.gitignore`.
- Rotate any credentials that were previously stored in plain text before pushing.
- In production, prefer injecting secrets via environment variables or a dedicated secrets manager (AWS Secrets Manager, GCP Secret Manager) rather than mounting config files into containers.
