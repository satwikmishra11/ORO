# CQRS Read Model & Consistency Notes

In Phase 9, we separated the read and write paths for fetching order statuses. We introduced a **CQRS (Command Query Responsibility Segregation)** pattern backed by Redis.

## Architecture

1. **Write Path:** Operations like `POST /orders` hit the primary database (PostgreSQL) and emit domain events to Kafka.
2. **Read Path:** `GET /orders/{id}/status` retrieves an `OrderView` JSON document exclusively from a Redis cache, entirely bypassing PostgreSQL.
3. **Synchronization (Projector):** A `ReadModelUpdater` Kafka listener consumes events from the `orders.events.v1`, `payments.events.v1`, `inventory.events.v1`, and `shipping.events.v1` topics and denormalizes the order status and timeline into the `OrderView` document in Redis.

## Staleness Windows

Since the read model is updated asynchronously via Kafka, it is **Eventually Consistent**. This creates a window of staleness:
- **Write commit to Read visibility:** When an order is created, the outbox relay must poll the database, publish the event to Kafka, and the `ReadModelUpdater` must consume it and write it to Redis. This takes 0.5s - 2s on average under normal conditions.
- **Micro-staleness:** Intermediate transitions (like `INVENTORY_PENDING`) may not be instantly visible if a user refreshes the page immediately after the payment succeeds.
- **Missing Data:** If a user requests an order status *immediately* after creating an order, before the `OrderCreatedV1` event has reached the `ReadModelUpdater`, the API returns a `404 Not Found` with a specific `"still processing"` message, instead of defaulting back to the Postgres database. This enforces strict isolation and prevents load on the primary DB during spikes.

## Mitigation: "Read Your Own Writes"

To improve the user experience and avoid confusion when the read model is lagging, clients should employ a "Read Your Own Writes" strategy:

1. **Client-side optimism:** The client can locally cache the `orderId` and an initial state (`CREATED`) when it receives the `201 Created` response.
2. **Polling with Version/ETags:** The client can poll the read endpoint. If it receives a `404`, it assumes the initial state it cached. The API could be enhanced to return an ETag based on the `lastUpdated` timestamp. The client can request `If-None-Match: <ETag>`, reducing bandwidth on repeated polling.
3. **Synchronous hint:** The write API (`POST /orders`) could return a token or timestamp. The client includes this timestamp in its read request. If the read model's data is older than the token, the backend could force a synchronous read from the primary database or hold the connection open (long polling) until the read model catches up. For this project, we prioritize system resilience and simply return a 404 hint.
