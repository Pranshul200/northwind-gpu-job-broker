# Northwind Shared GPU Job Broker

Python 3.10+ implementation of the fictional shared GPU broker described in `Take_Home_Exercise.docx`.

## Run

```bash
python3 -m pip install -e '.[test]'
uvicorn job_broker:app --reload
```

The HTTP service and SQLite database (`job_broker.db`) persist jobs, nodes, and node cost history. SQLite WAL is enabled.

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/jobs` | Submit `{team,gpus,estimated_minutes,priority,client_key?}` |
| `GET` | `/jobs/{id}` | Get one job |
| `GET` | `/jobs?state=queued` | List jobs, optionally filtered |
| `POST` | `/jobs/{id}/cancel` | Cancel queued/running job |
| `POST` | `/jobs/{id}/complete` | Complete with `{outcome:"succeeded"\| "failed"}` |
| `GET` | `/nodes` | List nodes and remaining GPUs |
| `POST` | `/clock/advance?minutes=N` | Advance simulated time and run scheduling/reaping |
| `GET` | `/cost?start=ISO&end=ISO` | Cost and GPU-hour report |
| `POST` | `/retrieve?query=...&k=5` | Free-text failure retrieval |
| `POST` | `/retrieval/retrieve` | Retrieval by `{query,log,k}` |

The HTTP submit response is the job's current state. Repeating the same `client_key` returns the original job.

## Scheduling and cost decisions

- Primary scheduling policy: high, then normal, then low priority; within a priority, oldest submission is first. High priority does not preempt running work.
- Existing team nodes are checked before launch. Nodes are isolated to one team, so data is never shared between teams. This deliberately favors the security opinion over maximum packing efficiency.
- Smallest node that fits is launched. Launches can fail in bursts and do not consume queue position; scheduling retries later. A launch becomes ready 4-8 simulated minutes later. Fake launches have a 3% permanent-failure rate.
- Idle reaper default is 10 minutes and can be changed when constructing `Broker`.
- Maximum 10 live nodes is enforced.
- Interruptible nodes are not used in the default policy. This avoids interruption complexity and 5% node loss while retaining regular capacity.
- Node billing starts at launch and has a 10-minute minimum. Billing is per simulated second, rounded by the implementation to whole seconds.
- Team cost includes node cost and node GPU-hours attributed to the team. Job GPU-hours are requested GPUs x actual running wall-clock hours. Idle GPU-hours are the difference between team node capacity GPU-hours and requested job GPU-hours.

## Restart and synthetic clock

Jobs, nodes, node launch/termination state, idempotency keys and accounting are in SQLite. Node launch/ready/billing times and the simulated clock are persisted. Restarting resumes the same clock; already alive nodes remain billed.

## Replay

```bash
python3 replay.py
```

The replay script:

- normalizes trace offsets to UTC;
- coerces out-of-contract `3` GPUs to `4` and `16` GPUs to `8` (the trace contains 3 and 16);
- submits rows in UTC order and uses `actual_minutes` as the running lifetime;
- replays `cancelled` and `failed` outcomes;
- calculates wait p50/p95 per team and node cost;
- compares priority/oldest-first scheduling with an arrival-order FIFO alternative.

## Retrieval

The `/retrieve` implementation is a TF-IDF word 1-2 gram cosine similarity index over all failure logs and resolutions. Results with zero similarity are omitted, so unrelated questions return no false-looking match. No external model or network dependency is used.

Run the labelled evaluation:

```bash
python3 - <<'PY'
from replay import evaluate_retrieval
print(evaluate_retrieval())
PY
```

## Tests

```bash
pytest -q
```

## Assumptions/cut scope

- A 3-GPU request is rounded up to the next supported 4-GPU size; a 16-GPU request is capped at the 8-GPU maximum supported node. These are the only trace values outside the contract.
- Permanent launch failures are modeled by failed starts and capacity bursts; queueing and retry happen automatically.
- High priority only changes queue order and never preempts a running job.
- The three-hour target is interpreted as implementation priority. Interruptible capacity, preemption and continuous provider polling are not implemented.

## AI use and timing

- AI tools used: GitHub Copilot / this coding assistant.
- Used for: DOCX extraction, project scaffolding, implementation review, replay wiring, test/doc generation.
- Started: 2026-12-13. Finished: same work session. Actual implementation/verification time: approximately 2 hours, including AI use.
