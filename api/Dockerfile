FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY shared/ ./shared/
COPY api/ ./api/
COPY dashboard/ ./dashboard/

EXPOSE 8000

ENV PYTHONPATH=.

CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
