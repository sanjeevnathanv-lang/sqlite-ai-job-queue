from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from db import init_db, enqueue_job, get_job, list_jobs, retry_job, get_metrics
from fastapi.responses import FileResponse

app = FastAPI(title="AI job Queue API")
init_db()

@app.get("/")
def home():
    return FileResponse("index.html")

class JobRequest(BaseModel):
    job_type: str
    payload: dict
    idempotency_key: str | None = None

@app.post("/jobs")
def create_job(req: JobRequest):
    job_id = enqueue_job(req.job_type, req.payload, req.idempotency_key)
    job = get_job(job_id)
    return {"job_id": job_id, "status": job["status"] if job else "PENDING"}

@app.get("/jobs/{job_id}")
def read_job(job_id: str):
       job = get_job(job_id)
       if job is None:
         raise HTTPException(status_code=404, detail="job not found")
       return job

@app.get("/jobs")
def read_jobs(limit: int = 50):
    return{"jobs": list_jobs(limit)}

@app.post("/jobs/{job_id}/retry")
def replay_job(job_id: str):
    if not retry_job(job_id):
        job = get_job(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="job not found")
        raise HTTPException(status_code=409, detail="only DEAD_LETTER jobs can be retried")
    return {"job_id": job_id, "status": "PENDING"}

@app.get("/metrics")
def read_metrics():
    return get_metrics()
