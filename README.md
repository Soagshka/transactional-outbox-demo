# Transactional Outbox Pattern — Spring Boot 3 Demo

[![CI](https://github.com/Soagshka/transactional-outbox-demo/actions/workflows/ci.yml/badge.svg)](https://github.com/Soagshka/transactional-outbox-demo/actions)
![Java](https://img.shields.io/badge/Java_17-ED8B00?style=flat&logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring_Boot_3-6DB33F?style=flat&logo=spring-boot&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=flat&logo=apache-kafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-316192?style=flat&logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-DC382D?style=flat&logo=redis&logoColor=white)

Production-ready implementation of the **Transactional Outbox** pattern — a solution to the dual-write problem in distributed systems.

## The Problem

When a service needs to **update its database AND publish an event to Kafka**, two things can go wrong:

```
❌ Naive approach:
1. Save order to PostgreSQL  ✅
2. Publish event to Kafka    💥 (crash, timeout, broker down)
   → Order saved, event never sent → data inconsistency
```

## The Solution

```
✅ Outbox pattern:
1. BEGIN TRANSACTION
2. Save order to orders table
3. Write event to outbox_events table   ← same TX, atomically
4. COMMIT

[Scheduler, every 1s]:
5. Read unpublished rows from outbox_events
6. Send to Kafka
7. Mark as published
```

Both writes succeed or both fail — no inconsistency possible.

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Order Service                           │
│                                                             │
│  POST /api/v1/orders                                        │
│         │                                                   │
│         ▼                                                   │
│  ┌─────────────────┐    ┌──────────────────────────────┐   │
│  │   OrderService  │    │         PostgreSQL            │   │
│  │                 │───▶│  ┌──────────┐ ┌───────────┐  │   │
│  │  @Transactional │    │  │  orders  │ │  outbox   │  │   │
│  │                 │    │  │          │ │  _events  │  │   │
│  └─────────────────┘    │  └──────────┘ └───────────┘  │   │
│                         └──────────────────────────────┘   │
│                                    ▲                        │
│  ┌─────────────────┐               │ SELECT WHERE           │
│  │ OutboxProcessor │───────────────┘ published=false        │
│  │  @Scheduled(1s) │                                        │
│  │                 │──────────────────────────────────────▶ │
│  └─────────────────┘         Kafka (order.created,          │
│                               order.confirmed, ...)         │
│  ┌─────────────────┐                                        │
│  │      Redis      │ ← Idempotency keys (24h TTL)          │
│  │                 │   Prevents duplicate orders on retry   │
│  └─────────────────┘                                        │
└─────────────────────────────────────────────────────────────┘
```

## Key Design Decisions

| Decision | Rationale |
|----------|-----------|
| **Outbox over 2PC** | 2PC requires distributed transaction coordinator; outbox uses only local DB transaction |
| **Partial index on outbox** | `WHERE published = false` — index stays small as events accumulate |
| **Redis idempotency** | Client retries don't create duplicate orders; TTL=24h covers all reasonable retry windows |
| **`acks=all` + idempotent producer** | No message loss even if Kafka leader fails mid-write |
| **At-least-once delivery** | Outbox may re-publish if service crashes after Kafka send but before DB commit — consumers must deduplicate |

## Tech Stack

- **Java 17** + **Spring Boot 3.2**
- **Apache Kafka** — event streaming
- **PostgreSQL 16** — persistent storage with Liquibase migrations
- **Redis 7** — idempotency key cache
- **TestContainers** — integration tests with real containers (no mocks)
- **Docker Compose** — local environment
- **GitHub Actions** — CI pipeline

## Running Locally

```bash
# Start infrastructure
docker-compose up -d

# Run the application
mvn spring-boot:run

# Create an order
curl -X POST http://localhost:8080/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "user-123",
    "amount": 99.99,
    "idempotencyKey": "unique-client-key-001"
  }'

# Confirm the order (replace with actual UUID from response)
curl -X POST http://localhost:8080/api/v1/orders/{orderId}/confirm
```

## Running Tests

Integration tests use TestContainers — no manual setup needed, Docker must be running.

```bash
mvn test
```

Tests verify:
- Order + outbox event written in same transaction
- Idempotency: duplicate requests return same order
- State machine: PENDING → CONFIRMED transition

## API

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/v1/orders` | Create order (idempotent) |
| `POST` | `/api/v1/orders/{id}/confirm` | Confirm pending order |
| `GET`  | `/actuator/health` | Health check |

### Request: Create Order
```json
{
  "customerId": "user-123",
  "amount": 99.99,
  "idempotencyKey": "client-generated-uuid"
}
```

### Response
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "customerId": "user-123",
  "amount": 99.99,
  "status": "PENDING",
  "createdAt": "2026-05-12T10:00:00Z"
}
```

## Related Patterns

- **Saga** — coordinates multi-service transactions using outbox for reliable event publishing
- **Idempotent Consumer** — pairs with outbox to handle at-least-once delivery on consumer side
- **Change Data Capture (CDC)** — alternative to polling outbox (Debezium reads PostgreSQL WAL)
