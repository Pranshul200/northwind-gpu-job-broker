import csv
from pathlib import Path

from job_broker import Broker, SubmitRequest

BASE_DIR = Path(__file__).resolve().parent
TRACE_PATH = BASE_DIR / "01a_trace.csv"
DATABASE_PATH = BASE_DIR / "job_broker.db"


def seed_demo_jobs(db_path: Path = DATABASE_PATH, trace_path: Path = TRACE_PATH) -> int:
    with trace_path.open(newline="") as trace_file:
        rows = list(csv.DictReader(trace_file))

    broker = Broker(str(db_path))
    try:
        for index, row in enumerate(rows):
            requested_gpus = int(row["gpus"])
            gpus = 4 if requested_gpus == 3 else 8 if requested_gpus > 8 else requested_gpus
            broker.submit(
                SubmitRequest(
                    team=row["team"],
                    gpus=gpus,
                    estimated_minutes=int(row["estimated_minutes"]),
                    priority=row["priority"],
                    client_key=f"demo-trace-{index}",
                )
            )
    finally:
        broker.close()

    return len(rows)


if __name__ == "__main__":
    row_count = seed_demo_jobs()
    print(
        f"Processed {row_count} trace rows into {DATABASE_PATH}. "
        "Existing demo jobs are reused when this command is run again."
    )
