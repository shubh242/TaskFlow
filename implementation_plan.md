# TaskFlow — Distributed Job Queue Implementation Plan

TaskFlow is a fault-tolerant distributed job queue designed to handle reliable webhook delivery. This document details the end-to-end architecture, component connections, deployment workflows, observability integrations, and a step-by-step milestone checklist to implement the project.

---

## Conceptual Overview: Why Webhooks & What this Project Solves

### The Core Problem in B2B SaaS Payments
In a closed, traditional bank (e.g., transferring money from Account A to Account B inside the same bank), the bank owns all database tables. The money transfer is a single atomic SQL transaction: deduct from A, add to B, record transaction, and update both balances in real-time.

However, in modern B2B SaaS payment platforms (like **PingPay**, Stripe, or PayPal):
1. **Sender** (End Customer) pays on a website.
2. **Payment Gateway** (PingPay) processes the credit card/bank transaction.
3. **Receiver / Merchant** (e.g., a merchant's Shopify store or custom backend) needs to know when the payment succeeded so they can fulfill the order (ship the items, activate a premium account, etc.).

Because the Merchant's server is completely external and independent of PingPay, PingPay *cannot* directly modify the Merchant's database. Instead, PingPay must *notify* the Merchant's server about the event. This notification is called a **Webhook** — an outbound HTTP POST request sent from PingPay to a URL registered by the Merchant.

```
+---------------+      1. Pay ($)      +-------------+
| End Customer  | -------------------> | PingPay API |
+---------------+                      +-------------+
                                              |
                                              | 2. Publish event (Kafka)
                                              v
+---------------+      3. HTTP POST    +-------------+
| Merchant Port | <------------------- | TaskFlow    |
| (Webhook URL) |   (Retry if down)    | Worker      |
+---------------+                      +-------------+
```

### Why Do We Need a Job Queue (Kafka & Redis)?
Why not just send the HTTP POST request directly inside the payment API handler?
* **Downstream Outages / Flakiness**: The merchant's server might be temporarily down (503 Service Unavailable, deploy in progress, database lock). If we call them synchronously and they fail, we lose the notification, the payment is complete, but the customer never gets their goods.
* **Response Latency**: The merchant's webhook handler might do heavy work (saving to DB, sending confirmation emails) taking 5-15 seconds. If PingPay calls them inline, our payment API threads will block waiting for them, causing resource exhaustion and slowing down our entire gateway.
* **Idempotency**: Due to network retries, a worker might deliver a webhook twice. The worker needs a fast way (Redis) to ensure it only processes and records each event exactly once, preventing double-shipping.

TaskFlow is the engine that sits between PingPay and the Merchant, ensuring that these notifications are buffered safely in **Kafka**, processed asynchronously by a **Worker Pool**, checked for duplication in **Redis**, and retried reliably with exponential backoff if the Merchant's server is unstable.

---

## 1. System Architecture & Component Connectivity

The diagram below illustrates how all parts of TaskFlow are connected, from the client request down to the observability stack and CI/CD pipelines.

```mermaid
graph TD
    %% Clients & API
    Client([Client / Payment Event]) -->|POST /payments| API[PingPay API: FastAPI]
    
    %% API to Kafka & Redis
    API -->|1. Generate Job ID & Check Idempotency| Redis[(Redis Key-Value Store)]
    API -->|2. Enqueue WebhookJob| Kafka[Apache Kafka Broker]
    
    %% Kafka Topics & Partitioning
    subgraph Kafka Broker [Apache Kafka Broker]
        direction TB
        TopicW["Topic: webhooks (Partitioned by customer_id)"]
        TopicDLQ["Topic: webhooks.dlq (Dead Letter Queue)"]
    end
    
    %% Workers & Processing
    Kafka -->|Consume WebhookJob| WP[Worker Pool: Python/Async]
    WP -->|1. SETNX done:job_id| Redis
    
    %% Deliveries
    WP -->|2. POST webhook payload| CustHealthy["Healthy Customer (:9001)"]
    WP -->|2. POST webhook payload| CustFlaky["Flaky Customer (:9002)"]
    WP -->|2. POST webhook payload| CustBroken["Broken Customer (:9003)"]
    
    %% Worker Retries and DLQ
    WP -->|Failures: Re-enqueue w/ backoff| Kafka
    WP -->|Max Retries / 4xx Fast Fail| TopicDLQ
    
    %% Observability
    Prom[Prometheus Server] -->|Scrape /metrics| API
    Prom -->|Scrape /metrics| WP
    Prom -->|Scrape Kafka Metrics| KafkaExp[Kafka Prometheus Exporter]
    Graf[Grafana Dashboard] -->|Query Metrics| Prom
    
    %% Deployment & Infrastructure
    subgraph Deployment Environments
        DockerComp[Local: Docker Compose]
        K8s[Prod/Staging: Kubernetes Cluster - Kind/Minikube/EKS]
    end
    
    %% CI/CD
    GHA[GitHub Actions CI/CD] -->|Run Lints/Tests| GitCode[GitHub Code Repo]
    GHA -->|Build & Push Docker Images| Registry[Docker Hub / GHCR]
    Registry -->|Pull Images| DockerComp
    Registry -->|Deploy Manifests| K8s
    
    style Kafka Broker fill:#f9f,stroke:#333,stroke-width:2px
    style Redis fill:#ff9,stroke:#333,stroke-width:2px
    style Prom fill:#ffb3ba,stroke:#333,stroke-width:2px
    style Graf fill:#baffc9,stroke:#333,stroke-width:2px
```

### Detailed Component Relationships

1. **PingPay API (FastAPI)**:
   - **Role**: Entrypoint for payment events.
   - **Input**: Receives external payload requests (e.g., `POST /payments`).
   - **Execution**: 
     1. Creates a unique `job_id` (UUID).
     2. Validates payload and extracts the `customer_id`.
     3. Publishes the `WebhookJob` to the Kafka `webhooks` topic.
   - **Connectivity**: Uses `aiokafka` (async Kafka client) to write to Kafka. Exposes a `/metrics` endpoint via `prometheus-client` for Prometheus scraping.

2. **Apache Kafka (Message Broker)**:
   - **Role**: Highly durable event streaming platform.
   - **Configuration**:
     - `webhooks` topic: Configured with multiple partitions (e.g., 3 partitions). Messages are partitioned using `customer_id` as the key. This guarantees that webhooks for a specific customer are delivered in strict sequential order, and a bottleneck or failure at one customer's endpoint will not block other customers' webhooks.
     - `webhooks.dlq` topic: Single partition topic to collect permanently failed webhooks for operator review.
   - **Connectivity**: Connects to the API (producer) and Workers (consumers). 

3. **Redis (State & Idempotency Store)**:
   - **Role**: Fast, in-memory cache for idempotency checks and deduplication.
   - **Execution**: 
     - Idempotency key: `done:{job_id}` with a Time-To-Live (TTL) of 24 hours.
     - Before executing a webhook POST, workers try to execute `SETNX done:{job_id} 1`. If it returns `0` (key already exists), the job is skipped (already processed).
   - **Connectivity**: Accessed by workers over TCP.

4. **Worker Pool (Async Python Consumer)**:
   - **Role**: Processes jobs from Kafka, performs HTTP calls, and handles retries.
   - **Execution**:
     - Continuously polls the `webhooks` Kafka topic.
     - Checks Redis for idempotency.
     - Performs an asynchronous HTTP POST to the customer's registered URL using `httpx` (with a strict 10-second timeout).
     - **Success (2xx)**: Sets the `done:{job_id}` key in Redis (if not set) and commits the Kafka partition offset.
     - **Transient Failure (5xx or Timeout)**: Increments `attemptCount`. If `attemptCount` < 5, calculates exponential backoff with jitter:
       $$\text{Delay} = \min(2^{\text{attemptCount}}, 60) + \text{random\_jitter}$$
       Republishes the job to Kafka with a `process_after` timestamp.
     - **Permanent/Client Failure (4xx or 5 attempts exhausted)**: Skips retries, publishes the message to `webhooks.dlq`, and commits the partition offset.
   - **Connectivity**: Kafka (consumer + producer for retries/DLQ), Redis (state check), HTTP Client (`httpx`), and Prometheus (metrics exporter).

5. **Observability Stack (Prometheus & Grafana)**:
   - **Prometheus**: Periodically pulls metrics from the API and Worker `/metrics` endpoints. Also scrapes Kafka broker/consumer lag metrics using a Prometheus Kafka Exporter.
   - **Grafana**: Pulls telemetry data from Prometheus to render real-time charts (throughput, p95 latency, retry rates, DLQ counts).

6. **Kubernetes & Local Orchestration**:
    - **Local Development (Multiple Isolated Containers)**: Each service (API, Worker, Kafka, Redis, etc.) runs in its own **separate, isolated container** (7 containers in total). They do *not* run inside a single container, which would violate containerization best practices. Instead, Docker Compose establishes a **private virtual network** (Docker Network) that lets these distinct containers discover and communicate with one another using container names (e.g., `redis://redis:6379`).
    
      ```mermaid
      graph TD
          subgraph Host ["Host (Laptop)"]
              Browser(["Browser"])
              Terminal(["Load Test Script"])
          end

          subgraph Net ["Docker Network"]
              API["PingPay API (FastAPI)"]
              Worker["Worker Pool"]
              MockCust["Mock Customers"]
              Kafka["Kafka Broker"]
              Redis["Redis Store"]
              Prom["Prometheus"]
              Graf["Grafana"]
          end

          Terminal -->|POST :8000| API
          Browser -->|GET :3000| Graf

          API -->|Write kafka:9092| Kafka
          Worker -->|Read kafka:9092| Kafka
          Worker -->|Dedup redis:6379| Redis
          Worker -->|POST :9001/2/3| MockCust

          Prom -->|Scrape metrics| API
          Prom -->|Scrape metrics| Worker
          Graf -->|Query metrics| Prom
      ```
    - **No External Dependencies**: You do not need any cloud accounts or external APIs to develop. The API and Worker containers point directly to the Redis and Kafka containers (using internal Docker service names like `redis:6379` and `kafka:9092`).
    - **Simulating Real-World Load**: A separate load testing script running on your laptop spawns thousands of concurrent HTTP POST connections to the API. This mimics thousands of external users paying at the same time. Since Kafka and Redis are running locally as real services, they handle the load exactly as they would in production, allowing you to test backpressure, consumer group scaling, and resource constraints entirely on your laptop.
    - **Kubernetes Pod Container Design**: In Kubernetes, the smallest deployable unit is a **Pod**. While a Pod can host multiple containers sharing a network space, TaskFlow deploys **one container per Pod** (e.g., one API container per API Pod, one Worker container per Worker Pod). This allows us to scale Worker Pods independently from API Pods.
      * *How to check container counts in K8s:* Running `kubectl get pods` displays a `READY` column (e.g., `1/1` indicates 1 container running out of 1 configured). Running `kubectl describe pod <pod-name>` lists the exact configuration of all containers within that Pod.
    - **Orchestration**: Kubernetes manifests (`deploy/k8s/`) specify:
      - `Deployment` and `Service` for the API.
      - `Deployment` for the Workers, paired with a `HorizontalPodAutoscaler` (HPA) to scale workers up/down based on consumer lag or CPU utilization.
      - Kubernetes ConfigMaps and Secrets to inject connection strings.

7. **CI/CD & GitHub Actions**:
   - Executes unit tests and linters on every PR.
   - Automatically builds Docker images and pushes them to GitHub Container Registry (GHCR) upon merging to `main`.

---

## 2. API Endpoints Design

| Service | Endpoint | Method | Payload / Query | Description |
| :--- | :--- | :--- | :--- | :--- |
| **PingPay API** | `/payments` | `POST` | `{"customer_id": "string", "amount": 100, "currency": "USD"}` | Enqueues a webhook job for the customer |
| **PingPay API** | `/metrics` | `GET` | *None* | Exposes Prometheus metrics (request counts, latency) |
| **PingPay API** | `/health` | `GET` | *None* | Healthcheck verifying Kafka and Redis connections |
| **Worker** | `/metrics` | `GET` | *None* | Exposes worker telemetry (processed count, retries, DLQs) |
| **Mock Customers** | `/webhook` | `POST` | `{"event": "payment.succeeded", ...}` | Simulated customer endpoints on different ports (Healthy `:9001`, Flaky `:9002`, Broken `:9003`) to represent independent merchant servers. |

### Real-World Customer Scenarios

* **Healthy Endpoint (`:9001`) — e.g., Shopify Storefront**: A shopper buys a product. Shopify's scalable servers are perfectly healthy. The webhook processes immediately, Shopify marks the order as paid, and returns `200 OK`.
* **Flaky Endpoint (`:9002`) — e.g., Boutique Store during Flash Sale**: A massive flash sale causes the boutique's database to lock up under heavy load, returning temporary `500` or `503` errors. The Worker retries the notification with exponential backoff. After a few seconds/minutes, the merchant database settles, the webhook succeeds, and the customer is shipped their purchase.
* **Broken Endpoint (`:9003`) — e.g., Deleted Server / URL Typo**: A merchant deletes their old endpoint or enters a typo (e.g. `http://mystore.com/webhook-typo`). Outbound HTTP calls continuously fail. To prevent looping forever, TaskFlow gives up after 5 attempts and dumps the message into the **Dead-Letter Queue (DLQ)** for manual operator intervention.

---

## 3. Detailed To-Dos Checklist (Milestones M1–M8)

The implementation will be completed incrementally. Here is the checklist of task steps:

### Milestone 1: Environment Setup & Core Pipeline (API & Kafka Queue)
- [ ] Initialize Python environment, dependencies (`fastapi`, `uvicorn`, `aiokafka`, `redis`, `httpx`, `prometheus-client`, `pytest`).
- [ ] Create `deploy/docker-compose.yml` to spin up Kafka (KRaft mode) and Redis.
- [ ] Implement the PingPay API (`api/`) with `POST /payments` which parses requests and enqueues a JSON-serialized `WebhookJob` to the Kafka `webhooks` topic.
- [ ] Implement a basic skeleton Worker (`worker/`) that connects to Kafka, consumes messages, and logs them to the console.
- [ ] Verify message flows from API to Kafka to Worker using a test script.

### Milestone 2: Webhook Delivery (Happy Path)
- [ ] Implement `examples/echo_server.py` representing a healthy customer endpoint (`:9001`) that returns HTTP `200`.
- [ ] Enhance Worker to perform async HTTP POST requests to customer endpoints using `httpx`.
- [ ] Add offset committing in Worker *only* after a successful `2xx` HTTP response is returned.
- [ ] Verify Scenario 1: API trigger successfully delivers webhook to `:9001` inline and commits Kafka offset.

### Milestone 3: Exponential Backoff & Retries
- [ ] Implement `examples/flaky_server.py` representing a customer returning HTTP `500` twice, then `200` (`:9002`).
- [ ] Implement exponential backoff retry logic inside the Worker.
- [ ] Implement the delayed-redelivery pattern:
  - Worker calculates `process_after` timestamp and increments `attemptCount`.
  - Republishes to the `webhooks` topic.
  - If a worker consumes a message with a future `process_after` time, it pauses consumption or sleeps briefly (or yields back) to wait for the target time, preventing busy-looping.
- [ ] Verify Scenario 2: Webhook eventually succeeds after 2 retries on flaky endpoint.

### Milestone 4: Dead-Letter Queue (DLQ) & Fast-Failing
- [ ] Implement `examples/broken_server.py` representing a dead customer endpoint returning HTTP `500` (`:9003`).
- [ ] Implement client-error fast-fail in Worker: HTTP `4xx` responses are not retried and route straight to DLQ.
- [ ] Implement DLQ publisher in Worker: after 5 attempts, or on a 4xx error, the job is published to `webhooks.dlq` topic and offset is committed.
- [ ] Verify Scenario 3: Broken endpoint requests fail, stop retrying, and accumulate in `webhooks.dlq`.

### Milestone 5: Idempotency Guards
- [ ] Integrate Redis client into the Worker.
- [ ] Implement the idempotency check: `SETNX done:{job_id} 1` with a 24-hour TTL before executing HTTP POST.
- [ ] Verify Scenario 4: Manually replay a job ID that already succeeded; confirm worker skips HTTP execution.

### Milestone 6: Observability (Prometheus & Grafana)
- [ ] Add Prometheus metrics to API and Worker (job throughput, request latency, retry count, DLQ rate).
- [ ] Configure Prometheus container in `docker-compose.yml` to scrape API and Workers.
- [ ] Configure Grafana container in `docker-compose.yml` with pre-loaded dashboards (`deploy/grafana/dashboard.json`).
- [ ] Verify metrics dashboards load and accurately display real-time transaction states.

### Milestone 7: Load Testing
- [ ] Write `examples/load_test.py` to fire 5,000 requests in 1 minute using `asyncio` and `httpx`.
- [ ] Run the load test against the healthy customer endpoint.
- [ ] Verify system stability: ensure zero lost jobs, low latency, and that metrics dashboard scales smoothly.

### Milestone 8: Kubernetes Deployment & CI/CD
- [ ] Write Kubernetes manifests:
  - API Deployment & Service.
  - Worker Deployment & Horizontal Pod Autoscaler (HPA).
  - ConfigMaps/Secrets for Redis and Kafka connection strings.
- [ ] Set up local Kubernetes environment using `kind` or `minikube`.
- [ ] Create GitHub Actions workflow (`.github/workflows/ci.yml`) to:
  - Run linting checks and unit tests.
  - Build Docker images for API and Worker.
  - Push images to GHCR or Docker Hub.
- [ ] Verify local K8s deployment pulls built images and successfully runs the end-to-end tests.

---

## 4. Hosting & Production Cloud Considerations (Free/Open-Source Stack)

To run this application in the cloud without incurring the costs of AWS, you can host the entire system using free/hobby tiers of modern open-source services while preserving industry-standard tech:

### 1. Compute & Long-Running Services (PaaS)
* **Vercel vs. Persistent Containers**: Vercel is specialized for serverless functions (stateless, short execution limits). Because Kafka consumers must run continuously to listen for new messages on partitions, a serverless runtime is **not suitable** for the worker pool.
* **Free/Low-Cost Alternatives**: Deploy both the PingPay API and Worker processes to:
  - **Render**: Offers a free tier for web services (API) and background workers (continuous worker processes).
  - **Railway**: Offers free trial credits and cheap, container-based runtimes for long-running processes.
  - **Fly.io**: Allows you to run small, persistent VM containers for free.

### 2. Managed Kafka & Redis (Hobby Tiers)
* **Upstash**: Offers a fully free tier for both serverless **Redis** and serverless **Kafka** (with full Kafka client protocol support). This is ideal for this project as it gives you real, industry-standard Kafka and Redis endpoints over the internet for $0.
* **Aiven**: Offers a free tier for Redis and PostgreSQL, and low-cost plans for developer Kafka clusters.

### 3. Observability & Telemetry
* **Grafana Cloud**: Offers a robust, permanently free tier that includes managed Prometheus scraping, metrics storage, and hosted Grafana dashboards. You can configure your local or Render-hosted services to push metrics directly to Grafana Cloud.

---

## 5. Verification & Testing Plan

### Automated Tests
- Run unit tests locally using pytest:
  `pytest tests/`
- Test Kafka integration using mock Kafka clusters or testcontainers.

### Manual / Integration Verification
- Execute `make demo` which fires up the Docker Compose stack and sequentially invokes:
  1. Happy path delivery.
  2. Retry-then-success delivery.
  3. DLQ delivery.
  4. Idempotency test (double delivery).
  5. Load test.
- Verify dashboard outputs at `http://localhost:3000` (Grafana).
