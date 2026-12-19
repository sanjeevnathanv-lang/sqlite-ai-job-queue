import os
import time
import threading
import db
from worker import run_worker


def run_benchmark(num_jobs: int, num_workers: int) -> None:
    db.DB_PATH = "bench.db"
    if os.path.exists(db.DB_PATH):
        os.remove(db.DB_PATH)
    db.init_db()

    for i in range(num_jobs):
        db.enqueue_job("classify_sentiment", {"text": f"Job {i} is fast and awesome"})

    stop_event = threading.Event()
    start = time.perf_counter()
    threads = []
    for i in range(1, num_workers + 1):
        t = threading.Thread(
            target=run_worker,
            args=(f"worker-{i}", stop_event),
            daemon=True,
        )
        t.start()
        threads.append(t)

    while True:
        conn = db.get_connection()
        done = conn.execute("SELECT COUNT(*) FROM jobs WHERE status = 'COMPLETED'").fetchone()[0]
        conn.close()
        if done == num_jobs:
            break
        time.sleep(0.05)

    elapsed = time.perf_counter() - start
    stop_event.set()
    for t in threads:
        t.join(timeout=2)
    throughput = round(num_jobs / elapsed, 2)
    print(f"Workers: {num_workers} | Jobs: {num_jobs} | Time: {elapsed:.2f}s | Speed: {throughput} jobs/sec")


if __name__ == "__main__":
    for workers in [1, 4, 8]:
        run_benchmark(1000, workers)