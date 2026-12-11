import uvicorn
from fastapi import FastAPI, Request, Response, status
import logging
from collections import defaultdict

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("flaky-server")

app = FastAPI(title="Flaky Customer Server (:9002)")

# Track attempts in memory: job_id -> count
attempts = defaultdict(int)

@app.post("/webhook")
async def webhook(request: Request, response: Response):
    job_id = request.headers.get("x-job-id")
    if not job_id:
        try:
            body = await request.json()
            job_id = body.get("job_id", "unknown_job")
        except Exception:
            job_id = "unknown_job"
        
    attempts[job_id] += 1
    attempt_num = attempts[job_id]
    
    if attempt_num <= 2:
        logger.warning(f"Flaky Server: Rejecting Job {job_id} (Attempt {attempt_num}/3) with HTTP 500")
        response.status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
        return {"status": "error", "detail": f"Temporary database error (attempt {attempt_num})"}
        
    logger.info(f"Flaky Server: Accepting Job {job_id} (Attempt {attempt_num}) with HTTP 200")
    return {"status": "success", "received": True, "attempts": attempt_num}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=9002)
