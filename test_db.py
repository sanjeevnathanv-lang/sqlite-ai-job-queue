import db
import time

def test_enqueue_and_get_job(tmp_path):
    db.DB_PATH = str(tmp_path/ "test.db")
    db.init_db()
    job_id = db.enqueue_job("send_email", {"to": "a@b.com"})
    job = db.get_job(job_id)
    assert job["status"] == "PENDING"
    assert job["job_type"] == "send_email"


def test_claim_next_job(tmp_path):
    db.DB_PATH = str(tmp_path/ "test.db")
    db.init_db()
    db.enqueue_job("send_email", {"to": "a@b.com"})
    claimed = db.claim_next_job("worker-1")
    assert claimed["status"] == "RUNNING"
    assert claimed["locked_by"] == "worker-1"

def test_claim_no_double_claim(tmp_path):
    db.DB_PATH = str(tmp_path/ "test.db")
    db.init_db()
    db.enqueue_job("send_email", {"to": "a@b.com"})
    first = db.claim_next_job("worker-1")
    second = db.claim_next_job("worker-2")
    assert first is not None
    assert second is None

def test_mark_completed(tmp_path):
    db.DB_PATH = str(tmp_path/ "test.db")
    db.init_db()
    db.enqueue_job("send_email", {"to": "a@b.com"})
    job = db.claim_next_job("worker-1")
    db.mark_completed(job["id"])
    updated = db.get_job(job["id"])
    assert updated["status"] == "COMPLETED"
    assert updated["locked_by"] is None

def test_mark_failed(tmp_path):
    db.DB_PATH = str(tmp_path/ "test.db")
    db.init_db()
    db.enqueue_job("send_email", {"to": "a@b.com"})
    job = db.claim_next_job("worker-1")
    db.mark_failed(job["id"], "timeout")
    updated = db.get_job(job["id"])
    assert updated["status"] == "RETRY_SCHEDULED"
    assert updated["attempts"] == 1
    assert updated["last_error"] == "timeout"
    assert updated["run_at"] > updated["created_at"]

def test_reclaim_stale_jobs(tmp_path):
    db.DB_PATH = str(tmp_path / "test.db")
    db.init_db()
    job_id = db.enqueue_job("send_email", {"to": "a@b.com"})
    db.claim_next_job("worker-1")
    time.sleep(0.005)
    reclaimed = db.reclaim_stale_jobs(lease_seconds=0)
    assert reclaimed == 1
    job = db.get_job(job_id)
    assert job["status"] == "PENDING"
    assert job["locked_by"] is None

def test_dead_letter_after_max_attempts(tmp_path):
    db.DB_PATH = str(tmp_path / "test.db")
    db.init_db()
    job_id = db.enqueue_job("summarize_text", {"text": "hello"})
    db.mark_failed(job_id, "429 rate limit")
    db.mark_failed(job_id, "429 rate limit")
    db.mark_failed(job_id, "429 rate limit")
    job = db.get_job(job_id)
    assert job["status"] == "DEAD_LETTER"
    assert job["attempts"] == 3

def test_idempotency_key(tmp_path):
    db.DB_PATH = str(tmp_path / "test.db")
    db.init_db()
    id1 = db.enqueue_job("summarize_text", {"text": "hi"}, idempotency_key="req-123")
    id2 = db.enqueue_job("summarize_text", {"text": "hi"}, idempotency_key="req-123")
    assert id1 == id2
    assert len(db.list_jobs()) == 1

def test_reclaim_stale_jobs_moves_to_dead_letter_after_max_attempts(tmp_path):
    db.DB_PATH = str(tmp_path / "test.db")
    db.init_db()
    job_id = db.enqueue_job("send_email", {"to": "a@b.com"})
    for expected_attempt in (1, 2):
        db.claim_next_job("worker-1")
        time.sleep(0.005)
        assert db.reclaim_stale_jobs(lease_seconds=0) == 1
        job = db.get_job(job_id)
        assert job["status"] == "PENDING"
        assert job["attempts"] == expected_attempt
    db.claim_next_job("worker-1")
    time.sleep(0.005)
    assert db.reclaim_stale_jobs(lease_seconds=0) == 1
    job = db.get_job(job_id)
    assert job["status"] == "DEAD_LETTER"
    assert job["attempts"] == 3

def test_stale_worker_cannot_overwrite_reclaimed_job(tmp_path):
    db.DB_PATH = str(tmp_path / "test.db")
    db.init_db()
    job_id = db.enqueue_job("send_email", {"to": "a@b.com"})
    db.claim_next_job("worker-1")
    time.sleep(0.005)
    assert db.reclaim_stale_jobs(lease_seconds=0) == 1
    db.claim_next_job("worker-2")
    assert db.mark_completed(job_id, {"from": "stale"}, worker_id="worker-1") is False
    assert db.mark_failed(job_id, "stale error", worker_id="worker-1") is False
    assert db.mark_completed(job_id, {"from": "fresh"}, worker_id="worker-2") is True
    job = db.get_job(job_id)
    assert job["status"] == "COMPLETED"
    assert '"fresh"' in job["result_json"]

def test_retry_dead_letter_job_and_metrics(tmp_path):
    db.DB_PATH = str(tmp_path / "test.db")
    db.init_db()
    j1 = db.enqueue_job("send_email", {"to": "a@b.com"})
    j2 = db.enqueue_job("send_email", {"to": "c@d.com"})
    assert db.retry_job(j1) is False  # cannot retry PENDING job
    for _ in range(3):
        db.mark_failed(j1, "boom")
    assert db.get_job(j1)["status"] == "DEAD_LETTER"
    metrics = db.get_metrics()
    assert metrics["total"] == 2
    assert metrics["by_status"]["DEAD_LETTER"] == 1
    assert metrics["by_status"]["PENDING"] == 1
    assert db.retry_job(j1) is True
    replayed = db.get_job(j1)
    assert replayed["status"] == "PENDING"
    assert replayed["attempts"] == 0
    assert replayed["last_error"] is None
    assert db.get_job(j2)["status"] == "PENDING"



