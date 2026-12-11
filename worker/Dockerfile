FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY shared/ ./shared/
COPY worker/ ./worker/

EXPOSE 8001

ENV PYTHONPATH=.

CMD ["python", "worker/main.py"]
