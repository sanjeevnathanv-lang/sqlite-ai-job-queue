# Task Queue & Worker Service

SQLite-backed task queue with a multi-threaded worker pool, FastAPI HTTP API, CLI, and a small status dashboard. Supports optional Gemini API integration for text summarization and sentiment classification, with a deterministic local fallback when no API key is configured.

## How it works

```mermaid
flowchart LR
    C[Dashboard / CLI / Client] -->|POST /jobs| A[FastAPI API]
    A -->|enqueue_job| DB[(SQLite WAL)]
    W[Worker Pool] -->|BEGIN IMMEDIATE claim| DB
    W -->|optional| G[Gemini API]
    W -->|COMPLETED| DB
    W -->|fail + backoff| DB
    W -->|max attempts| DLQ[DEAD_LETTER]
    R[Stale Reclaimer] -->|expired lease| DB
```

- Jobs are claimed atomically via `BEGIN IMMEDIATE` and `UPDATE ... RETURNING *` so multiple workers never pick up the same job.
- Failed jobs retry with exponential backoff + jitter (`2^attempts + U(0, 1)`) and move to `DEAD_LETTER` after `max_attempts` (default `3`).
- `worker_id` lease checks prevent a slow worker from overwriting a job that has already been reclaimed.
- `idempotency_key` deduplicates concurrent inserts at the database level via a `UNIQUE` constraint.

## Setup

```bash
pip install -r requirements.txt
```

Optional: set `GEMINI_API_KEY` (and `GEMINI_MODEL`, default `gemini-2.5-flash`) to enable live Gemini calls for `summarize_text` and `classify_sentiment`. Without it, both run locally in mock mode.

## Usage

Start the API and dashboard (`http://127.0.0.1:8000`):

```bash
uvicorn api:app --reload
```

Start the worker pool (4 worker threads + 1s stale-job reclaimer):

```bash
python worker.py
```

CLI:

```bash
python cli.py enqueue classify_sentiment '{"text": "This queue is fast and awesome"}'
python cli.py status <job_id>
python cli.py run-worker worker-1
```

## API

- `GET /` — Dashboard UI (`index.html`)
- `POST /jobs` — Enqueue a job (`{"job_type", "payload", "idempotency_key"?}`)
- `GET /jobs/{job_id}` — Fetch a single job
- `GET /jobs?limit=50` — List recent jobs
- `POST /jobs/{job_id}/retry` — Replay a `DEAD_LETTER` job
- `GET /metrics` — Queue totals and counts grouped by status

## Tests & Benchmarks

```bash
pytest -v
python benchmark.py
```

Results running 1,000 `classify_sentiment` jobs in mock mode:

| Workers | Jobs | Time | Throughput |
| --- | --- | --- | --- |
| 1 | 1,000 | 25.68s | 38.94 jobs/sec |
| 4 | 1,000 | 19.12s | 52.31 jobs/sec |
| 8 | 1,000 | 14.33s | 69.80 jobs/sec |

Throughput scales sub-linearly (1.79x from 1 to 8 workers) because SQLite serializes writes under `BEGIN IMMEDIATE` — trading raw write concurrency for strict single-claim guarantees and zero external dependencies.
