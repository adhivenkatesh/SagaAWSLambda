# Event-Driven Saga Choreography — AWS Lambda, SQS & DynamoDB (.NET 9)

![AWS Lambda CI/CD](https://github.com)

A serverless, event-driven Saga Choreography implementation built with **.NET 9 Custom Linux Runtime (`provided.al2023`)**, **AWS Lambda**, **Amazon SQS**, **Amazon DynamoDB**, **Amazon API Gateway (HTTP API v2.0)**, and **GitHub Actions Docker CI/CD**.

---

## Architecture & Event-Routed Lambdas

1. **`order-api-lambda` (`OrderLambda` | `HANDLER_MODE=HTTP`):** Fronted by **Amazon API Gateway (HTTP API v2.0)** (`POST /orders`, `GET /orders`, `GET /orders/{id}`). Persists `Pending` orders in DynamoDB `Orders` and publishes `OrderCreatedEvent` to SQS `order-created` (`202 Accepted`).
2. **`payment-lambda` (`PaymentLambda`):** Auto-routes SQS events by `EventSourceArn`:
   - `order-created` -> Charges order (`Amount <= 1000`), writes to DynamoDB `Payments`, and emits `PaymentProcessedEvent`.
   - `stock-failed-payment` -> Executes compensating refund (`Status = Refunded`).
3. **`inventory-lambda` (`InventoryLambda`):** Consumes `payment-processed`, checks DynamoDB `Inventory` (`LAPTOP`), deducts stock and emits `StockReservedEvent`—or emits parallel `StockFailedEvent` messages to `stock-failed-order` and `stock-failed-payment`.
4. **`order-events-lambda` (`OrderLambda` | `HANDLER_MODE=EVENTS`):** Auto-routes `stock-reserved`, `stock-failed-order`, and `payment-failed` to transition DynamoDB `Orders` to **`Confirmed`** or **`Cancelled`**.

---

## Tech Stack & AWS Services

| Layer | AWS Service / Implementation |
| :--- | :--- |
| **Compute** | .NET 9 Custom Runtime (`provided.al2023` self-contained `bootstrap` binary) on AWS Lambda (`x86_64`) |
| **API Entry Point** | Amazon API Gateway (HTTP API, Payload Format 2.0) |
| **Messaging** | 6 Amazon SQS Queues (`order-created`, `payment-processed`, `payment-failed`, `stock-reserved`, `stock-failed-order`, `stock-failed-payment`) |
| **Database-per-Service** | 3 Amazon DynamoDB Tables (`Orders`, `Payments`, `Inventory`) |
| **Observability & CI/CD** | Amazon CloudWatch Logs (`CorrelationId` traces) + GitHub Actions matrix container push to Docker Hub |

---

## API Verification (Postman)

- **Happy Path (`Confirmed`):** `POST /orders` -> `{"productId":"LAPTOP","quantity":1,"amount":500}` (`202 Accepted` -> `GET /orders/{id}` returns `"Confirmed"`)
- **Compensating Rollback (`Cancelled` + `Refunded`):** `POST /orders` -> `{"productId":"LAPTOP","quantity":12,"amount":500}` (`202 Accepted` -> `GET /orders/{id}` returns `"Cancelled"`)

---

## Container Deployment Guide (AWS Lambda + Amazon ECR)

1. Push container images automatically via `.github/workflows/docker-cicd.yml` to Docker Hub (`saga-aws-order-lambda`, `saga-aws-payment-lambda`, `saga-aws-inventory-lambda`).
2. Retag and push the images into **Amazon ECR** (`<ACCOUNT_ID>about:sanitized<service>:latest`).
3. In **AWS Lambda -> Create function -> Container image**, select the ECR image URI, set **Memory = 512 MB**, **Timeout = 15 sec**, `SQS_BASE_URL`, and `HANDLER_MODE` (`HTTP` / `EVENTS`), and attach **API Gateway (HTTP API v2.0)** and **SQS Triggers**.
