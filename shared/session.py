import hashlib
import hmac
import os
import secrets

SESSION_COOKIE = "taskflow_session"
_configured_secret = os.getenv("TASKFLOW_SESSION_SECRET")
if os.getenv("TASKFLOW_ENV") == "production" and not _configured_secret:
    raise RuntimeError("TASKFLOW_SESSION_SECRET must be configured in production")
SESSION_SECRET = (_configured_secret.encode() if _configured_secret else secrets.token_bytes(32))

def new_session_id() -> str:
    return secrets.token_urlsafe(24)

def session_cookie(session_id: str) -> str:
    signature = hmac.new(SESSION_SECRET, session_id.encode(), hashlib.sha256).hexdigest()
    return f"{session_id}.{signature}"

def verify_session_cookie(value: str | None) -> str | None:
    if not value or "." not in value:
        return None
    session_id, signature = value.rsplit(".", 1)
    expected = hmac.new(SESSION_SECRET, session_id.encode(), hashlib.sha256).hexdigest()
    if hmac.compare_digest(signature, expected) and 16 <= len(session_id) <= 128:
        return session_id
    return None

def session_root(session_id: str) -> str:
    return f"taskflow:session:{session_id}"

def generation_root(session_id: str, generation: int) -> str:
    return f"{session_root(session_id)}:generation:{generation}"

def job_root(job) -> str:
    return generation_root(job.session_id, job.generation)
