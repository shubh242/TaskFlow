import uvicorn
from fastapi import FastAPI, Request, Response, status
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("broken-server")

app = FastAPI(title="Broken Customer Server (:9003)")

@app.post("/webhook")
async def webhook(request: Request, response: Response):
    try:
        body = await request.json()
        job_id = body.get("job_id") or request.headers.get("x-job-id", "unknown_job")
    except Exception:
        job_id = "unknown_job"
        
    logger.warning(f"Broken Server: Rejecting Job {job_id} with HTTP 500")
    response.status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
    return {"status": "error", "detail": "Database is corrupt/offline"}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=9003)
