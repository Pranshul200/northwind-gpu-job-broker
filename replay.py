import csv
import json
import random
import statistics
from datetime import datetime, timedelta, timezone
from pathlib import Path

from job_broker import Broker, SubmitRequest, utcnow, set_clock


def parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def percentile(values: list[int], p: float) -> float:
    if not values:
        return 0.0
    values = sorted(values)
    position = (len(values) - 1) * p
    lower = int(position)
    upper = min(lower + 1, len(values) - 1)
    fraction = position - lower
    return values[lower] * (1 - fraction) + values[upper] * fraction


def replay(db_path: str, fairness_policy: str = "priority") -> dict:
    Path(db_path).unlink(missing_ok=True)
    random.seed(42)
    broker = Broker(db_path, idle_minutes=10, fairness_policy=fairness_policy)
    with open("01a_trace.csv", newline="") as f:
        rows = list(csv.DictReader(f))
    rows.sort(key=lambda r: parse_utc(r["submitted_at"]))
    earliest = parse_utc(rows[0]["submitted_at"])
    set_clock(broker.db, earliest)

    pending_completion = {}
    job_ids = []
    job_actual = {}

    for row in rows:
        now = parse_utc(row["submitted_at"])
        set_clock(broker.db, now)
        broker.tick()

        for jid, (outcome, actual_minutes) in job_actual.items():
            if jid not in pending_completion:
                job = broker.get_job(jid)
                if job["state"] == "running":
                    started = datetime.fromisoformat(job["started_at"])
                    pending_completion[jid] = (
                        outcome,
                        started + timedelta(minutes=actual_minutes),
                    )

        due_ids = [jid for jid, (_, due) in pending_completion.items() if due <= now]
        for jid in due_ids:
            outcome, _ = pending_completion.pop(jid)
            job = broker.get_job(jid)
            if job["state"] == "running":
                if outcome == "cancelled":
                    broker.cancel(jid)
                elif outcome == "failed":
                    broker.complete(jid, "failed")
                else:
                    broker.complete(jid, "succeeded")

        requested_gpus = int(row["gpus"])
        replay_gpus = 4 if requested_gpus == 3 else 8 if requested_gpus > 8 else requested_gpus
        result = broker.submit(SubmitRequest(
            team=row["team"],
            gpus=replay_gpus,
            estimated_minutes=int(row["estimated_minutes"]),
            priority=row["priority"],
            client_key=f"trace-{rows.index(row)}",
        ))
        job_ids.append(result["id"])
        job_actual[result["id"]] = (row["outcome"], int(row["actual_minutes"]))
        if result["state"] == "running":
            started = datetime.fromisoformat(result["started_at"])
            pending_completion[result["id"]] = (row["outcome"], started + timedelta(minutes=int(row["actual_minutes"])))

    final_now = utcnow(broker.db)
    if pending_completion:
        final_now = max(final_now, *(due for outcome, due in pending_completion.values()))
    while pending_completion:
        jid = min(pending_completion, key=lambda key: pending_completion[key][1])
        outcome, due = pending_completion.pop(jid)
        set_clock(broker.db, due)
        job = broker.get_job(jid)
        if job["state"] == "running":
            if outcome == "cancelled":
                broker.cancel(jid)
            elif outcome == "failed":
                broker.complete(jid, "failed")
            else:
                broker.complete(jid, "succeeded")
        broker.tick()
    set_clock(broker.db, max(final_now, utcnow(broker.db)) + timedelta(minutes=1))
    broker.tick()

    waits_by_team = {}
    for jid in job_ids:
        job = broker.get_job(jid)
        waits_by_team.setdefault(job["team"], []).append(job["wait_seconds"] or 0)
    wait_report = {
        team: {
            "p50_minutes": round(percentile(values, 0.50) / 60, 2),
            "p95_minutes": round(percentile(values, 0.95) / 60, 2),
        }
        for team, values in sorted(waits_by_team.items())
    }
    start = earliest.isoformat()
    end = utcnow(broker.db).isoformat()
    cost = broker.cost_report(start, end)
    broker.close()
    return {"policy": fairness_policy, "wait": wait_report, "cost": cost,
            "submitted": len(job_ids)}


def evaluate_retrieval() -> dict:
    from retrieval import LOGS, search
    with open("01c_retrieval_queries.jsonl") as f:
        queries = [json.loads(line) for line in f if line.strip()]
    totals = {"p3": [], "p5": []}
    for query in queries:
        expected = set(query["expected_ids"])
        if not expected:
            continue
        for k in (3, 5):
            results = search(query["query"], k=k)
            hits = sum(1 for result in results if result["id"] in expected)
            totals[f"p{k}"].append(hits / k)
    return {
        "p3": round(statistics.mean(totals["p3"]), 4) if totals["p3"] else 0.0,
        "p5": round(statistics.mean(totals["p5"]), 4) if totals["p5"] else 0.0,
        "questions": len(totals["p3"]),
    }


if __name__ == "__main__":
    priority = replay("/tmp/northwind_priority.db", "priority")
    fifo = replay("/tmp/northwind_fifo.db", "fifo")
    retrieval = evaluate_retrieval()
    print(json.dumps({"priority": priority, "fifo": fifo, "retrieval": retrieval}, indent=2))
