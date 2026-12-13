import json
from pathlib import Path
from typing import Optional

from fastapi import FastAPI
from pydantic import BaseModel
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity

BASE = Path(__file__).resolve().parent
with (BASE / "01b_failure_logs.jsonl").open() as f:
    LOGS = [json.loads(line) for line in f if line.strip()]

VECTORIZER = TfidfVectorizer(
    lowercase=True,
    ngram_range=(1, 2),
    sublinear_tf=True,
    stop_words="english",
    max_features=20000,
)
CORPUS = [log["log"] + " " + log["resolution"] for log in LOGS]
MATRIX = VECTORIZER.fit_transform(CORPUS)


class RetrievalRequest(BaseModel):
    query: Optional[str] = None
    log: Optional[str] = None


def search(query: str, k: int = 5) -> list[dict]:
    scores = cosine_similarity(VECTORIZER.transform([query]), MATRIX)[0]
    ranked = sorted(range(len(LOGS)), key=lambda i: (-scores[i], LOGS[i]["id"]))
    results = []
    for i in ranked[:k]:
        if scores[i] <= 0:
            continue
        results.append({
            "id": LOGS[i]["id"],
            "team": LOGS[i]["team"],
            "log": LOGS[i]["log"],
            "resolution": LOGS[i]["resolution"] or None,
            "score": round(float(scores[i]), 6),
        })
    return results


app = FastAPI(title="Northwind Failure Retrieval")


@app.post("/retrieve")
def retrieve(req: RetrievalRequest, k: int = 5):
    query = req.query or req.log or ""
    if not query:
        return {"results": [], "warning": "query or log required"}
    return {"query": query, "results": search(query, k)}
