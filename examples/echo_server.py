import uvicorn
from fastapi import FastAPI, Request
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("echo-server")

app = FastAPI(title="Healthy Customer Server (:9001)")

@app.post("/webhook")
async def webhook(request: Request):
    body = await request.json()
    logger.info(f"Received webhook: {body}")
    return {"status": "success", "received": True}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=9001)
