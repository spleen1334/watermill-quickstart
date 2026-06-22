# Watermill Quickstart — Go Event-Driven Learning Workspace

This repository is a personal Go/Golang learning workspace for the Three Dots Labs Watermill quickstart training. It contains small Watermill/Kafka exercises plus an applied user-service project. It is not production software.

## Learning Goals

- Learn Watermill publishers, subscribers, routers, and message payloads.
- Practice Kafka-compatible messaging with Redpanda.
- Use Watermill CQRS helpers for typed event publishing and processing.
- Connect HTTP commands, PostgreSQL persistence, and asynchronous domain events.
- Understand simple event fan-out and handler consumer groups.

## Tech Stack

- Go / Golang
- Watermill and Watermill Kafka
- Redpanda/Kafka
- PostgreSQL
- Echo HTTP framework
- SQLx and pgx
- Docker Compose for local infrastructure

## Application Domain

The applied `project/` module models a small user service:

- register users over HTTP
- update user email over HTTP
- store user state in PostgreSQL
- publish `UserRegistered` and `UserEmailUpdated` events
- process events asynchronously for email and CRM integrations

## Architecture Overview

- `01-start/`: setup context for the training.
- `02-basics/`: focused Watermill examples for publish, subscribe, router, payloads, and CQRS.
- `project/`: end-to-end app combining HTTP, database writes, event publishing, and event processing.
- `go.work`: ties the training modules together.

## Project Structure

```text
wattermill-quickstart/
├── 01-start/           # training setup context
├── 02-basics/          # Watermill basics examples
├── project/            # applied user-service project
├── go.work
└── go.work.sum
```

Note: the folder name is spelled `wattermill-quickstart` locally, but the technology is Watermill.

## Running Locally

Run from a specific module. For the applied project:

```bash
cd project
docker compose up -d
export KAFKA_ADDR=localhost:9093
export POSTGRES_URL='postgres://user:password@localhost:5432/db?sslmode=disable'
export GATEWAY_ADDR='http://localhost:8888'
go run .
```

## Tests

Run Go checks from the workspace root or individual module folders:

```bash
go test ./...
```

Some runtime behavior depends on Redpanda/PostgreSQL containers.

## Configuration / Secrets

- Docker Compose uses local demo credentials such as `POSTGRES_PASSWORD=password`.
- These are training defaults only and not production credentials.
- Keep local `.env` files, keys, generated data, and tool state out of version control.

## Notes For Future Study

- Compare this quickstart with later outbox/idempotency patterns.
- Review event publishing inside transaction flow and its consistency trade-offs.
- Add integration tests around event processing with local containers.
- Study Watermill middleware, retries, and poison-message handling.

## Git / Remote Publishing

- Intended GitHub repository: `spleen1334/watermill-quickstart`.
- Publish as a Go event-driven learning workspace.
- Exercise prompt files are ignored because training content may be copyrighted.

## Suggested GitHub Topics

- go
- golang
- learning-project
- watermill
- event-driven
- kafka
- redpanda
- cqrs
- postgresql
- docker-compose
- messaging
- pubsub

## Status

- Personal learning workspace.
- Event-driven Go quickstart and applied user-service project.
- Not production software.
