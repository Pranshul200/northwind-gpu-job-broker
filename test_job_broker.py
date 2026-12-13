import os
import tempfile

from fastapi.testclient import TestClient

from job_broker import Broker, SubmitRequest, utcnow
from replay import evaluate_retrieval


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
