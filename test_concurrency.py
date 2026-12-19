import json
import time
import threading
import db
from worker import run_worker

def test_100_jobs_four_workers(tmp_path):
    db.DB_PATH = str(tmp_path / "concurrent.db")
    db.init_db()
    job_ids = []
    for i in range(100):
         jid = db.enqueue_job(
             "classify_sentiment",
             {"text": f"job{i} is fast and awesome"}
         )
         job_ids.append(jid)
    stop_event = threading.Event()
    threads = []
    for i in range(1, 5):
        t = threading.Thread(
            target=run_worker,
            args=(f"worker-{i}", stop_event),
            daemon=True,
    )
        t.start()
        threads.append(t)

    deadline = time.time() + 15
    while time.time() < deadline:
      jobs = db.list_jobs(limit=200)
      done = [j for j in jobs if j["status"] == "COMPLETED"]
      if len(done) == 100:
         break
      time.sleep(0.1)

    stop_event.set()
    for t in threads:
        t.join(timeout=2)
    final_jobs = db.list_jobs(limit=200)
    completed = [j for j in final_jobs if j["status"] == "COMPLETED"]
    assert len(completed) == 100
    assert {j["id"] for j in completed} == set(job_ids)
    sample = json.loads(completed[0]["result_json"])
    assert sample["sentiment"] == "positive"