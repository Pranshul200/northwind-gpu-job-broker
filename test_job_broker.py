import os
import tempfile

from fastapi.testclient import TestClient

from job_broker import Broker, SubmitRequest, utcnow
from replay import evaluate_retrieval
from seed_demo import seed_demo_jobs


def test_submit_is_idempotent_and_cancelled():
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    os.unlink(path)
    broker = Broker(path)
    req = SubmitRequest(team="vision", gpus=1, estimated_minutes=30,
                        priority="normal", client_key="same-key")
    first = broker.submit(req)
    second = broker.submit(req)
    assert first["id"] == second["id"]
    cancelled = broker.cancel(first["id"])
    assert cancelled["state"] == "cancelled"
    broker.close()


def test_api_submit_and_retrieve():
    from job_broker import app
    client = TestClient(app)
    response = client.post("/retrieve", params={"query": "GPU memory exhausted"})
    assert response.status_code == 200
    assert response.json()["results"]


def test_retrieval_precision():
    metrics = evaluate_retrieval()
    assert metrics["p3"] >= 0.85
    assert metrics["p5"] >= 0.75


def test_seed_demo_jobs_is_repeatable_and_normalizes_trace_gpu_sizes(tmp_path):
    trace_path = tmp_path / "trace.csv"
    trace_path.write_text(
        "submitted_at,team,gpus,estimated_minutes,actual_minutes,priority,outcome\n"
        "2025-03-03T01:57:00Z,vision,3,15,8,normal,succeeded\n"
        "2025-03-03T02:08:00Z,speech,16,60,156,high,failed\n"
    )
    db_path = tmp_path / "seed.db"

    assert seed_demo_jobs(db_path, trace_path) == 2
    assert seed_demo_jobs(db_path, trace_path) == 2

    broker = Broker(str(db_path))
    try:
        jobs = broker.list_jobs()
        assert len(jobs) == 2
        assert sorted(job["gpus"] for job in jobs) == [4, 8]
    finally:
        broker.close()
