import json
import os
import time
import threading

def call_gemini(prompt: str) -> str | None:
    api_key = os.environ.get("GEMINI_API_KEY")
    if not api_key:
        return None
    from google import genai
    client = genai.Client(api_key=api_key)
    response = client.models.generate_content(
        model=os.environ.get("GEMINI_MODEL", "gemini-2.5-flash"),
        contents=prompt,
    )
    return response.text.strip()

from db import init_db, enqueue_job, claim_next_job, mark_completed, mark_failed, reclaim_stale_jobs

def handle_send_email(payload: dict) -> None:
    print("sending email to:", payload["to"])
    time.sleep(1)

def handle_webhook(payload: dict) -> None:
    if payload.get("should_fail"):
       raise RuntimeError("Webhook returned 500 error")
    print("webhook delivered to:", payload["url"])
def handle_summarize_text(payload: dict) -> dict:
    text = payload.get("text", "")
    ai_summary = call_gemini(f"Summarize this text in 1-2 short sentences:\n\n{text}")
    if ai_summary:
        return {"summary": ai_summary, "word_count": len(text.split()), "mode": "gemini"}
    sentences = [s.strip() for s in text.split(".") if s.strip()]
    summary = ". ".join(sentences[:2]) + ("." if sentences else "")
    return {"summary": summary, "word_count": len(text.split()), "mode": "mock"}


def handle_classify_sentiment(payload: dict) -> dict:
    text = payload.get("text", "")
    ai_label = call_gemini(
        f"Classify the sentiment of this text as exactly one word: positive, negative, or neutral.\n\n{text}"
    )
    if ai_label:
        return {"sentiment": ai_label.lower(), "mode": "gemini"}
    lower = text.lower()
    pos_words = ["good", "great", "love", "fast", "awesome"]
    neg_words = ["bad", "slow", "error", "fail", "hate"]
    pos = sum(1 for w in pos_words if w in lower)
    neg = sum(1 for w in neg_words if w in lower)
    label = "positive" if pos > neg else ("negative" if neg > pos else "neutral")
    return {"sentiment": label, "positive_hits": pos, "negative_hits": neg, "mode": "mock"}

HANDLERS = {
        "send_email": handle_send_email,
        "webhook": handle_webhook,
        "summarize_text": handle_summarize_text,
        "classify_sentiment": handle_classify_sentiment,
}

def log_event(event: str, **fields) -> None:
    record = {"event": event, "ts": time.time(), **fields}
    print(json.dumps(record))

def run_worker(worker_id: str, stop_event: threading.Event = None) -> None:
    print(f"{worker_id} started...")
    while stop_event is None or not stop_event.is_set():
        job = claim_next_job(worker_id)
        if job is None:
            time.sleep(1)
            continue

        try:
            start = time.perf_counter()
            payload = json.loads(job["payload_json"])
            handler = HANDLERS.get(job["job_type"])
            if handler is None:
                raise ValueError(f"Unknown job type: {job['job_type']}")
            result = handler(payload)
            updated = mark_completed(job["id"], result, worker_id=worker_id)
            duration_ms = round((time.perf_counter() - start) * 1000, 2)
            if updated:
                log_event("job_completed", worker=worker_id, job_id=job["id"], job_type=job["job_type"], duration_ms=duration_ms)
            else:
                log_event("job_completion_skipped", worker=worker_id, job_id=job["id"], job_type=job["job_type"], duration_ms=duration_ms)

        except Exception as e:
            duration_ms = round((time.perf_counter() - start) * 1000, 2)
            updated = mark_failed(job["id"], str(e), worker_id=worker_id)
            if updated:
                log_event("job_failed", worker=worker_id, job_id=job["id"], job_type=job["job_type"], duration_ms=duration_ms, error=str(e))
            else:
                log_event("job_failure_skipped", worker=worker_id, job_id=job["id"], job_type=job["job_type"], duration_ms=duration_ms, error=str(e))

def run_worker_pool(num_workers: int = 4) -> None:
     stop_event = threading.Event()
     threads = []
     for i in range(1, num_workers + 1):
         t = threading.Thread(
             target=run_worker,
             args=(f"worker-{i}", stop_event),
             daemon=True,
          )
         t.start()
         threads.append(t)
     try:
          while True:
              reclaimed = reclaim_stale_jobs(lease_seconds=30)
              if reclaimed > 0:
                 print("Reclaimed stale jobs:", reclaimed)
              time.sleep(1)
     except KeyboardInterrupt:
            print("Stopping workers...")
            stop_event.set()
            for t in threads:
                t.join(timeout=2) 



if __name__=="__main__":
    init_db()
    enqueue_job("send_email", {"to": "test@example.com"})
    enqueue_job("webhook", {"url": "https://example.com", "should_fail": True})
    run_worker_pool(4)