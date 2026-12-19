import sqlite3
import json
import uuid
import random
from datetime import datetime, timezone, timedelta

DB_PATH = "jobs.db"

def get_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=5.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 5000;")
    return conn

def init_db() -> None:
    conn = get_connection()
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("""
	CREATE TABLE IF NOT EXISTS jobs(
          id TEXT PRIMARY KEY,
	  job_type TEXT NOT NULL,
	  attempts INTEGER NOT NULL DEFAULT 0,
	  max_attempts INTEGER NOT NULL DEFAULT 3,
	  payload_json TEXT NOT NULL,
	  locked_at TEXT,
	  locked_by TEXT,
	  created_at TEXT NOT NULL,
	  updated_at TEXT NOT NULL,
          last_error TEXT,
          result_json TEXT,
          status TEXT NOT NULL,
	  run_at TEXT NOT NULL,
          idempotency_key TEXT UNIQUE
);
""")
    conn.execute("""
 	CREATE INDEX IF NOT EXISTS idx_jobs_claimable
	ON JOBS (status,run_at,created_at)
""")
    conn.close()
def enqueue_job(job_type: str, payload: dict, idempotency_key: str = None) -> str:
    conn = get_connection()
    if idempotency_key is not None:
        existing = conn.execute(
            "SELECT id FROM jobs WHERE idempotency_key = ?",
            (idempotency_key,),
        ).fetchone()
        if existing:
            conn.close()
            return existing["id"]

    job_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc).isoformat()
    payload_str = json.dumps(payload)
    try:
        conn.execute(
            """
            INSERT INTO jobs (id, job_type, payload_json, idempotency_key, status, run_at, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (job_id, job_type, payload_str, idempotency_key, "PENDING", now, now, now),
        )
    except sqlite3.IntegrityError:
        if idempotency_key is not None:
            existing = conn.execute(
                "SELECT id FROM jobs WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            if existing:
                conn.close()
                return existing["id"]
        conn.close()
        raise
    conn.close()
    return job_id
def claim_next_job(worker_id: str):
    now = datetime.now(timezone.utc).isoformat()
    conn = get_connection()
    
    conn.execute("BEGIN IMMEDIATE")
    row = conn.execute(
      """
      UPDATE jobs
      SET status = 'RUNNING', locked_by = ?, locked_at = ?, updated_at = ?
      WHERE id = (
         SELECT id FROM jobs
         WHERE status IN ('PENDING', 'RETRY_SCHEDULED') AND run_at <= ? 
         ORDER BY run_at ASC, created_at ASC
         LIMIT 1
     )
     RETURNING *
     """,
     (worker_id, now, now, now),
    ).fetchone()
    conn.execute("COMMIT")
    conn.close()
 
    if row is None:
       return None
    return dict(row)
def mark_completed(job_id: str, result: dict = None, worker_id: str = None) -> bool:
    now = datetime.now(timezone.utc).isoformat()
    result_str = json.dumps(result) if result is not None else None
    conn = get_connection()
    if worker_id is not None:
        cursor = conn.execute(
            """
            UPDATE jobs
            SET status = 'COMPLETED', result_json = ?, locked_by = NULL, locked_at = NULL, updated_at = ?
            WHERE id = ? AND status = 'RUNNING' AND locked_by = ?
            """,
            (result_str, now, job_id, worker_id),
        )
    else:
        cursor = conn.execute(
            """
            UPDATE jobs
            SET status = 'COMPLETED', result_json = ?, locked_by = NULL, locked_at = NULL, updated_at = ?
            WHERE id = ?
            """,
            (result_str, now, job_id),
        )
    updated = cursor.rowcount > 0
    conn.close()
    return updated

def mark_failed(job_id: str, error_msg: str, worker_id: str = None) -> bool:
    now = datetime.now(timezone.utc)
    conn = get_connection()
    if worker_id is not None:
        row = conn.execute(
            "SELECT attempts, max_attempts FROM jobs WHERE id = ? AND status = 'RUNNING' AND locked_by = ?",
            (job_id, worker_id),
        ).fetchone()
    else:
        row = conn.execute(
            "SELECT attempts, max_attempts FROM jobs WHERE id = ?",
            (job_id,),
        ).fetchone()
    if row is None:
        conn.close()
        return False

    new_attempts = row["attempts"] + 1
    if new_attempts >= row["max_attempts"]:
        if worker_id is not None:
            cursor = conn.execute(
                """
                UPDATE jobs
                SET status = 'DEAD_LETTER', attempts = ?, last_error = ?, locked_by = NULL, locked_at = NULL, updated_at = ?
                WHERE id = ? AND status = 'RUNNING' AND locked_by = ?
                """,
                (new_attempts, error_msg, now.isoformat(), job_id, worker_id),
            )
        else:
            cursor = conn.execute(
                """
                UPDATE jobs
                SET status = 'DEAD_LETTER', attempts = ?, last_error = ?, locked_by = NULL, locked_at = NULL, updated_at = ?
                WHERE id = ?
                """,
                (new_attempts, error_msg, now.isoformat(), job_id),
            )
    else:
        delay = (2 ** new_attempts) + random.uniform(0, 1)
        next_run = (now + timedelta(seconds=delay)).isoformat()
        if worker_id is not None:
            cursor = conn.execute(
                """
                UPDATE jobs
                SET status = 'RETRY_SCHEDULED', attempts = ?, last_error = ?, run_at = ?, locked_by = NULL, locked_at = NULL, updated_at = ?
                WHERE id = ? AND status = 'RUNNING' AND locked_by = ?
                """,
                (new_attempts, error_msg, next_run, now.isoformat(), job_id, worker_id),
            )
        else:
            cursor = conn.execute(
                """
                UPDATE jobs
                SET status = 'RETRY_SCHEDULED', attempts = ?, last_error = ?, run_at = ?, locked_by = NULL, locked_at = NULL, updated_at = ?
                WHERE id = ?
                """,
                (new_attempts, error_msg, next_run, now.isoformat(), job_id),
            )
    updated = cursor.rowcount > 0
    conn.close()
    return updated

def get_job(job_id: str):
    conn = get_connection()
    row = conn.execute(
         "SELECT * FROM jobs WHERE id = ?",
         (job_id,),
      ).fetchone()
    conn.close()
    return dict(row) if row else None
def list_jobs(limit: int = 50):
    conn = get_connection()
    rows = conn.execute(
           "SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?",
            (limit,),
       ).fetchall()
    conn.close()
    return [dict(row) for row in rows]

def reclaim_stale_jobs(lease_seconds: int = 30) -> int:
    now = datetime.now(timezone.utc)
    cutoff = (now - timedelta(seconds=lease_seconds)).isoformat()
    conn = get_connection()
    cursor = conn.execute(
       """
       UPDATE jobs
       SET status = CASE WHEN attempts + 1 >= max_attempts THEN 'DEAD_LETTER' ELSE 'PENDING' END,
           attempts = attempts + 1,
           last_error = CASE WHEN attempts + 1 >= max_attempts THEN 'Lease expired (max attempts reached)' ELSE last_error END,
           locked_by = NULL,
           locked_at = NULL,
           updated_at = ?
       WHERE status = 'RUNNING' AND locked_at < ?
       """,
       (now.isoformat(), cutoff),
    )

    reclaimed = cursor.rowcount
    conn.close()
    return reclaimed

def retry_job(job_id: str) -> bool:
    now = datetime.now(timezone.utc).isoformat()
    conn = get_connection()
    cursor = conn.execute(
        """
        UPDATE jobs
        SET status = 'PENDING',
            attempts = 0,
            last_error = NULL,
            locked_by = NULL,
            locked_at = NULL,
            run_at = ?,
            updated_at = ?
        WHERE id = ? AND status = 'DEAD_LETTER'
        """,
        (now, now, job_id),
    )
    updated = cursor.rowcount > 0
    conn.close()
    return updated

def get_metrics() -> dict:
    conn = get_connection()
    rows = conn.execute(
        "SELECT status, COUNT(*) AS cnt FROM jobs GROUP BY status"
    ).fetchall()
    conn.close()
    counts = {row["status"]: row["cnt"] for row in rows}
    return {
        "total": sum(counts.values()),
        "by_status": counts,
    }

if __name__=="__main__":
      init_db()
      new_id = enqueue_job("send_email", {"to": "test@example.com"})
      first = claim_next_job("worker-1")
      print("worker 1 claimed:", first)
      mark_completed(first["id"], worker_id="worker-1")
      print("Marked completed:", first["id"])
      second = claim_next_job("worker-2")
      print("worker 2 claimed:", second)
      print("Enqueued job:", new_id)
      print("database ready!")

    