# Northwind Shared GPU Job Broker

A Python 3.10+ prototype of a shared GPU job broker. It exposes a FastAPI service for submitting and scheduling simulated GPU jobs, records jobs and simulated node costs in SQLite, and provides local text retrieval over the included failure logs.

This project does not provision real GPUs or use external datasets or models. All sample inputs are included in this repository.

## Requirements

- Python 3.10 or newer
- `pip`

## Install and run

Run these commands from the project directory:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e '.[test]'
uvicorn job_broker:app --reload
```

The API listens at `http://127.0.0.1:8000`. Interactive API documentation is available at:

- `http://127.0.0.1:8000/docs`
- `http://127.0.0.1:8000/redoc`

The application stores its SQLite database in `job_broker.db` beside the source files. Jobs and simulated time persist across server restarts. The database is created automatically; it is initially empty unless you seed it or submit jobs.

## Load optional demo jobs

To populate the application database with jobs from the included trace, run this once from the project directory, after installing dependencies and before starting the API:

```bash
python seed_demo.py
```

The command reads `01a_trace.csv` and submits its jobs to the same `job_broker.db` used by the API. It maps each trace row to the API's supported submission fields (`team`, `gpus`, `estimated_minutes`, and `priority`). Trace GPU requests of 3 are rounded up to 4; requests above 8 are capped at 8, matching the replay behavior.

Seeding is optional and is not performed automatically at startup. It does not erase existing data. Stable idempotency keys mean running it again reuses the demo jobs instead of adding duplicates. The trace's historical `submitted_at` values are not applied: seeded jobs are submitted at the database's current simulated time. The `actual_minutes` and `outcome` fields are used by replay, not by this seed command; the live API requires clients to complete jobs explicitly.

After seeding and starting the API, you can inspect jobs at `http://127.0.0.1:8000/docs` or use:

```bash
curl -sS http://127.0.0.1:8000/jobs
```

If the database already contains jobs, this lists those too. To try the service without demo data, skip the seed command and submit jobs through the API.

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/jobs` | Submit a job with `team`, `gpus`, `estimated_minutes`, and optional `priority` and `client_key` |
| `GET` | `/jobs` | List jobs; optionally filter with `?state=queued` |
| `GET` | `/jobs/{id}` | Get one job; returns 404 if the ID does not exist |
| `POST` | `/jobs/{id}/cancel` | Cancel a queued or running job |
| `POST` | `/jobs/{id}/complete` | Complete a running job with `{"outcome":"succeeded"}` or `{"outcome":"failed"}` |
| `GET` | `/nodes` | List simulated nodes and free GPU capacity |
| `POST` | `/clock/advance?minutes=N` | Advance simulated time and run scheduling and idle-node cleanup |
| `GET` | `/cost?start=ISO&end=ISO` | Get a simulated cost and GPU-hours report |
| `POST` | `/retrieve?query=...&k=5` | Search failure logs using query parameters |
| `POST` | `/retrieval/retrieve?k=5` | Search failure logs with a JSON body containing `query` or `log` |

Example submission:

```bash
curl -sS -X POST http://127.0.0.1:8000/jobs \
  -H 'Content-Type: application/json' \
  -d '{"team":"vision","gpus":1,"estimated_minutes":30,"priority":"normal","client_key":"demo-001"}'
```

Supported GPU requests are 1, 2, 4, or 8. Priorities are `high`, `normal`, or `low`; the default is `normal`. `estimated_minutes` must be positive. Repeating a submission with the same `client_key` returns the original job.

## Scheduling and simulation

- Jobs are ordered by priority (high, normal, low), then submission time. High-priority jobs do not preempt running jobs.
- Nodes are isolated to one team. The broker tries existing ready nodes for that team before launching another node.
- Simulated node capacities are 1, 4, and 8 GPUs. New nodes take 4–8 simulated minutes to become ready; the broker allows at most 10 starting or ready nodes.
- Capacity failures are simulated as temporary bursts: an initial launch attempt has a 15% failure chance, followed by two failed attempts in that burst. Scheduling retries on subsequent broker ticks.
- Ready nodes with no running jobs are terminated after 10 idle simulated minutes.
- The simulated clock advances only when `/clock/advance` is called. Jobs do not complete automatically when their estimate elapses; clients must call `/complete` or `/cancel`.
- Node costs and GPU-hours are simulated estimates, not cloud-provider billing. The default node rates are defined in `job_broker.py`.

## Replay and retrieval evaluation

The replay script compares priority scheduling with FIFO using the included job trace. It replays actual durations and outcomes, reports per-team wait percentiles and simulated costs, and evaluates retrieval. Replay uses separate temporary databases under `/tmp`; it does not seed or modify the application's `job_broker.db`.

Run it from the project directory:

```bash
python replay.py
```

To run only the labelled retrieval evaluation:

```bash
python -c 'from replay import evaluate_retrieval; print(evaluate_retrieval())'
```

The retrieval implementation builds a local TF-IDF word unigram/bigram index from the included failure logs. It requires no network access or external model. Results with zero similarity are omitted.

## Tests

```bash
pytest -q
```

## Included data and implementation

- `01a_trace.csv`: sample job submissions, durations, priorities, and outcomes used by seeding and replay.
- `01b_failure_logs.jsonl`: failure logs and resolutions indexed by retrieval.
- `01c_retrieval_queries.jsonl`: labelled queries used to evaluate retrieval.
- `job_broker.py`: broker logic, SQLite persistence, and main API.
- `retrieval.py`: failure-log indexing and retrieval API.
- `replay.py`: trace replay and retrieval evaluation.
- `seed_demo.py`: optional, repeat-safe loader for demo jobs in the application database.
- `test_job_broker.py`: broker and retrieval tests.

The design follows the exercise in `Take_Home_Exercise.docx`. It is a simulation-focused take-home implementation; interruptible capacity, preemption, continuous provider polling, real GPU provisioning, and production authentication are outside its scope.
