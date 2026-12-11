import asyncio
import subprocess
import time
import os
import sys
import httpx
import uuid
from aiokafka import AIOKafkaProducer
from shared.models import WebhookJob

processes = []

async def start_process(command, name):
    print(f"Starting {name}...")
    p = await asyncio.create_subprocess_exec(
        *command,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        env=os.environ.copy()
    )
    processes.append((p, name))
    return p

async def log_reader(p, name):
    """Reads stdout of a process and prints it with a prefix to show execution flow."""
    try:
        while True:
            line = await p.stdout.readline()
            if not line:
                break
            line_str = line.decode('utf-8', errors='ignore').strip()
            if line_str:
                print(f"[{name}] {line_str}")
    except asyncio.CancelledError:
        pass

async def main():
    # Verify docker compose environment is healthy
    print("Verifying infrastructure status...")
    try:
        res = subprocess.run(
            ["docker", "compose", "-f", "deploy/docker-compose.yml", "ps"],
            capture_output=True,
            text=True
        )
        if "taskflow-kafka" not in res.stdout or "taskflow-redis" not in res.stdout:
            print("Error: taskflow-kafka and/or taskflow-redis are not running in Docker.")
            print("Please run `make infra-up` first.")
            sys.exit(1)
    except Exception as e:
        print(f"Failed to check Docker status: {e}")
        sys.exit(1)

    python_bin = sys.executable or "./.venv/bin/python"
    
    # Configure PYTHONPATH environment variable
    env = os.environ.copy()
    env["PYTHONPATH"] = "."
    os.environ["PYTHONPATH"] = "."

    log_tasks = []
    try:
        # Start customer servers
        await start_process([python_bin, "examples/echo_server.py"], "EchoServer")
        await start_process([python_bin, "examples/flaky_server.py"], "FlakyServer")
        await start_process([python_bin, "examples/broken_server.py"], "BrokenServer")
        
        # Start API & Worker
        p_api = await asyncio.create_subprocess_exec(
            python_bin, "-m", "uvicorn", "api.main:app", "--port", "8000",
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            env=env
        )
        processes.append((p_api, "PingPayAPI"))
        
        p_worker = await asyncio.create_subprocess_exec(
            python_bin, "worker/main.py",
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            env=env
        )
        processes.append((p_worker, "Worker"))

        # Start background log tasks
        log_tasks = [
            asyncio.create_task(log_reader(p, name))
            for p, name in processes
        ]

        print("\nWaiting 4 seconds for servers to initialize...\n")
        await asyncio.sleep(4)

        async with httpx.AsyncClient(timeout=10.0) as client:
            # Scenario 1: Happy Path
            print("\n" + "="*50)
            print("SCENARIO 1: Happy Path (Webhook delivery to healthy customer)")
            print("="*50)
            print("POST /payments to API (customer_id: healthy_customer, webhook: http://localhost:9001/webhook)")
            r = await client.post("http://localhost:8000/payments", json={
                "customer_id": "healthy_customer",
                "amount": 100.0,
                "currency": "USD",
                "webhook_url": "http://localhost:9001/webhook"
            })
            print(f"API Response: {r.status_code} - {r.json()}")
            await asyncio.sleep(3)

            # Scenario 2: Flaky (Retry-then-success)
            print("\n" + "="*50)
            print("SCENARIO 2: Flaky (Temporary failure, retry with exponential backoff)")
            print("="*50)
            print("POST /payments to API (customer_id: flaky_customer, webhook: http://localhost:9002/webhook)")
            r = await client.post("http://localhost:8000/payments", json={
                "customer_id": "flaky_customer",
                "amount": 250.0,
                "currency": "USD",
                "webhook_url": "http://localhost:9002/webhook"
            })
            print(f"API Response: {r.status_code} - {r.json()}")
            print("Waiting 10 seconds for worker to retry and successfully deliver...")
            await asyncio.sleep(10)

            # Scenario 3: Broken (Dead Letter Queue)
            print("\n" + "="*50)
            print("SCENARIO 3: Broken (Permanent failure, moves to DLQ)")
            print("="*50)
            print("POST /payments to API (customer_id: broken_customer, webhook: http://localhost:9003/webhook)")
            r = await client.post("http://localhost:8000/payments", json={
                "customer_id": "broken_customer",
                "amount": 500.0,
                "currency": "USD",
                "webhook_url": "http://localhost:9003/webhook"
            })
            print(f"API Response: {r.status_code} - {r.json()}")
            print("Waiting 10 seconds for worker to perform backoff retries...")
            await asyncio.sleep(10)

            # Scenario 4: Idempotency Demo
            print("\n" + "="*50)
            print("SCENARIO 4: Idempotency (Prevent double processing)")
            print("="*50)
            print("Directly publishing two identical WebhookJobs to Kafka to simulate retry delivery...")
            
            producer = AIOKafkaProducer(bootstrap_servers="localhost:29092")
            await producer.start()
            try:
                job_id = f"demo-idempotency-{uuid.uuid4()}"
                job = WebhookJob(
                    job_id=job_id,
                    customer_id="idempotent_customer",
                    url="http://localhost:9001/webhook",
                    payload={"event": "payment.succeeded", "amount": 99.0}
                )
                job_json = job.model_dump_json().encode('utf-8')
                
                print(f"Sending first copy of job {job_id}...")
                await producer.send_and_wait("webhooks", value=job_json, key=b"idempotent_customer")
                
                print(f"Sending duplicate copy of job {job_id}...")
                await producer.send_and_wait("webhooks", value=job_json, key=b"idempotent_customer")
            finally:
                await producer.stop()
                
            print("Waiting 4 seconds to observe worker output...")
            await asyncio.sleep(4)

    except Exception as e:
        print(f"Error occurred during demo execution: {e}")
    finally:
        print("\n" + "="*50)
        print("CLEANING UP BACKGROUND PROCESSES")
        print("="*50)
        # Cancel logging tasks
        for task in log_tasks:
            task.cancel()
            
        # Terminate processes
        for p, name in processes:
            print(f"Terminating {name}...")
            try:
                p.terminate()
                await p.wait()
            except Exception as e:
                print(f"Error terminating {name}: {e}")
        print("\nDemo finished successfully!")

if __name__ == "__main__":
    asyncio.run(main())
