import uuid
import time
from typing import Dict, Any
from pydantic import BaseModel, Field

class WebhookJob(BaseModel):
    job_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    customer_id: str
    url: str
    payload: Dict[str, Any]
    attempt_count: int = 0
    max_attempts: int = 5
    process_after: float = Field(default_factory=time.time)
    accepted_at: float = Field(default_factory=time.time)
    session_id: str = "legacy"
    run_id: str = "legacy"
    generation: int = 0
    endpoint_config: Dict[str, Any] = Field(default_factory=dict)
