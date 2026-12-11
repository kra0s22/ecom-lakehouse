# 🛒 ecom-lakehouse

[![ci](https://github.com/kra0s22/ecom-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/kra0s22/ecom-lakehouse/actions/workflows/ci.yml)

**Local-first (0€)** e-commerce lakehouse: from an API to a queryable **star schema**,
with orchestration, streaming and observability — all reproducible on a laptop.

```
 API ─► raw ─► bronze ─► [dbt] staging ─► marts ─┐
  (S3)   (S3)   (Delta)                          │
                                                 ├─► 📊 Dashboard
 Kafka ─► Spark Structured Streaming ─► silver ──┘      (:8501)
  (Redpanda)        (Delta + checkpoint)

              Airflow (:8080) orchestrates everything
```

## 🧱 Stack
| layer | technology |
|---|---|
| Ingestion | Python (requests + boto3 + tenacity), **offline fallback** to a fixture |
| Storage | **versitygw** (S3, path-style, `:7070`) + **Delta Lake** |
| Transformation | **Spark 3.5** (Linux container) + **dbt-duckdb** (star schema + tests) |
| Orchestration | **Airflow 2.10** (LocalExecutor, metadata in Postgres) |
| Streaming | **Redpanda** (Kafka API) → **Spark Structured Streaming** (checkpoint = exactly-once) |
| Observability | `metrics` table + quality gate + alerts + **Streamlit** |
| CI | **GitHub Actions** (ruff · pytest · dbt parse · compose config) |

## 🚀 Quickstart
```powershell
cd ecom-lakehouse
.\scripts\up.ps1        # postgres + s3 + spark + airflow + dashboard + redpanda
```
- **Airflow** → http://localhost:8080 (`admin` / `admin`)
- **Dashboard** → http://localhost:8501
  - **Observability**: freshness, volume, duration, tests, lineage (`metrics` table)
  - **Business**: orders, units, revenue by category/month, top products & customers (dbt marts)
- **S3 (versitygw)** → http://localhost:7070

### Pipelines
```
DAG ecom_pipeline    ingest → bronze → dbt_seed → dbt_run → dbt_test → publish_metrics → check_quality
DAG stream_orders    produce_events → stream_to_silver   (Kafka → Delta micro-batch)
```

## 📁 Structure
```
ingestion/       extractor (API -> raw NDJSON) + Kafka producer + fixtures (fallback)
spark/           Dockerfile + jobs/ (batch F2/F3 + streaming 15_*)
dbt/             staging (views) + marts (star schema) + tests + seeds
airflow/         Dockerfile + dags/ (ecom_pipeline, stream_orders)
observability/   publish_metrics.py · check_quality.py · dashboard.py (+ pages/Business)
infra/           docker-compose.yml (postgres, s3, spark, airflow, dashboard, redpanda)
tests/           pytest (pure logic: extractor, quality gate)
scripts/         up.ps1 / down.ps1
```

## 🧠 Design decisions
- **Native Windows does not work for Spark** (NativeIO) -> Spark runs in a **Linux container**.
- **Airflow only ORCHESTRATES**: Spark is launched in its own container (`docker exec`) — running
  Spark inside Airflow starves the scheduler JVM.
- **Portable dbt host<->container** with `{{ env_var('DBT_S3_ENDPOINT', ...) }}` (same code, two environments).
- **Source robustness**: `retries` + **fallback to a local snapshot** when the API is unreachable.
- **Metrics as data**: a `metrics` table you can query, chart and alert on with SQL.
- **Streaming that fits Airflow**: `trigger(availableNow=True)` turns it into a micro-batch that stops.
- **CI without infra**: validates lint, logic, SQL (parse) and infra (compose) — not the full pipeline.

## 🔬 Observability (5 dimensions)
`rows` (volume) · `freshness_minutes` (freshness) · `tests_failed` (quality) ·
`duration_seconds` (performance) · `source_used` (**lineage**: `api` vs `fixture`).

## ✅ CI
```
ruff check .                # lint
pytest -q                   # pure-logic tests
dbt parse --profiles-dir .  # validate the dbt project
docker compose config -q    # validate the infra
```

## 📚 Living documentation
`NOTAS.md` — learning notes (gitignored). Each phase (F1…F8) is one commit.

## 📄 License
MIT — see [LICENSE](LICENSE).

