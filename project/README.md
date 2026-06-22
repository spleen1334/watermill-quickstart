# Watermill Quickstart Project (Learning Monolith Service)

This `project` directory is the applied, end-to-end version of concepts introduced in:

- `01-start` (setup context)
- `02-basics` (publish, subscribe, router, payloads, CQRS)

It is a learning project for using Watermill with Go, Kafka (Redpanda), HTTP APIs, and PostgreSQL.

## Learning Goal

Build a small user service that:

- accepts HTTP requests (`register user`, `update email`),
- stores user state in Postgres,
- publishes domain events via Watermill,
- processes events asynchronously to call external systems (email + CRM).

## Architecture Overview

- HTTP/API layer: `http.go` (Echo)
- DB/migrations + transactions: `db.go`
- Event definitions: `events.go`
- Watermill wiring: `watermill.go`
- External integrations: `clients.go`
- App bootstrap/concurrency lifecycle: `main.go`

Runtime dependencies:

- Kafka-compatible broker (Redpanda in `docker-compose.yaml`)
- Postgres
- Gateway mock APIs (`/crm-api/...` and `/emails-api/...`)

## Core Request/Event Flow

### 1) User registration

1. `POST /users` writes user row in Postgres.
2. Publishes `UserRegistered` event using Watermill `EventBus`.
3. Event is published to shared topic `events`.
4. Router "splitter" consumer reads `events` and republishes to event-name topic (`UserRegistered`).
5. EventProcessor handlers consume `UserRegistered` and:
- send welcome email,
- send user to CRM.

### 2) User email update

1. `POST /users/:id/email` updates email in Postgres.
2. Publishes `UserEmailUpdated` event.
3. Same splitter route sends event to `UserEmailUpdated` topic.
4. Event handlers:
- confirm new email,
- notify old email about change.

## Which Techniques From `01-start` + `02-basics` Are Used

### `01-start` setup

- Local training stack (gateway + Kafka + Postgres) is used directly by this project.

### `02-basics/01-publish`

- Explicit Kafka publisher construction (`kafka.NewPublisher`).
- Message/event publishing to topics (`EventBus` on top of publisher).

### `02-basics/02-subscribe`

- Explicit Kafka subscriber construction (`kafka.NewSubscriber`).
- Subscriber Sarama config with `OffsetOldest` for first-run visibility.
- In this project, ack/nack is mostly handled by Router/EventProcessor based on handler errors.

### `02-basics/03-router`

- `message.Router` is the orchestration center.
- `AddConsumerHandler` is used for the "splitter" pattern:
- consume from `events`,
- republish to event-specific topics.
- Router middleware usage (`Recoverer` + custom logging middleware).

### `02-basics/04-payloads`

- Structured payloads (Go structs) serialized/deserialized as JSON.
- Event payloads are typed structs (`UserRegistered`, `UserEmailUpdated`).

### `02-basics/05-cqrs`

- `cqrs.EventBus` for publishing typed events.
- `cqrs.EventProcessor` for typed handlers.
- Topic generation by event name for subscriptions.
- Per-handler subscriber constructor with distinct consumer groups (`params.HandlerName`).

## Watermill-Specific Design in This Project

1. Shared ingest topic (`events`) keeps publishing simple from HTTP layer.
2. Splitter handler fan-outs events to concrete event-type topics.
3. EventProcessor handlers remain strongly typed and focused on business actions.
4. Router and HTTP server are run concurrently with graceful shutdown coordination.

## Files to Read First

- `main.go`: startup and process lifecycle
- `watermill.go`: publisher/subscriber/router/event bus/event processor wiring
- `http.go`: where events are produced from HTTP commands
- `events.go`: domain event contracts

## How to Run (Quick)

1. Start infra from this directory:

```bash
docker compose up -d
```

2. Set environment variables (example):

```bash
export KAFKA_ADDR=localhost:9093
export POSTGRES_URL='postgres://user:password@localhost:5432/db?sslmode=disable'
export GATEWAY_ADDR='http://localhost:8888'
```

3. Run app:

```bash
go run .
```

4. Test endpoints:

- `POST /users`
- `POST /users/:id/email`
- `GET /users/:id`
- `GET /health`

## Important Note for Learning Context

In `http.go`, events are published inside request transaction flow but not transactionally coupled to DB commit (explicitly marked in comments). That tradeoff is intentional for this stage of training and is typically improved in later patterns (e.g., outbox).
