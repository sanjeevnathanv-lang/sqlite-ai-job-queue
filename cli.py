import sys
import json
from db import init_db, enqueue_job, get_job
from worker import run_worker
def main():
    init_db()
    if len(sys.argv) < 2:
        print("Usage: python cli.py [enqueue | status | run-worker]")
        return
    command = sys.argv[1]
    if command == "enqueue":
        job_type = sys.argv[2]
        payload = json.loads(sys.argv[3])
        job_id = enqueue_job(job_type, payload)
        print("Enqueued job:", job_id)
    elif command == "status":
        job_id = sys.argv[2]
        job = get_job(job_id)
        print(job)
    elif command == "run-worker":
        worker_id = sys.argv[2] if len(sys.argv) > 2 else "worker-1"
        run_worker(worker_id)
    else:
        print("Unknown command:", command)

if __name__=="__main__":
 main()
