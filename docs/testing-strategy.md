# Testing Strategy

This repository employs a comprehensive testing strategy tailored for an event-driven microservices architecture. It ranges from isolated unit tests to full system end-to-end (E2E) integration tests running against containerized infrastructure using Testcontainers.

## 1. Unit Tests
Unit tests ensure that the core business logic of individual services functions correctly in isolation.

- **Scope:** Domain models, isolated service methods, stateless utilities.
- **Frameworks:** JUnit 5, Mockito.
- **Rules:** 
  - No database or messaging infrastructure is started.
  - Dependencies (repositories, external clients, etc.) are mocked.
  - Extremely fast execution times.
  - Verified edge cases without integration latency.
- **Examples:**
  - `OrderServiceTest`: Verifies domain order validation.
  - `PaymentServiceTest`: Validates balance deduction algorithms and insufficient balance logic.
  - `InventoryServiceTest`: Asserts stock availability checks and logic.

## 2. Component/Integration Tests
Component integration tests verify that a single service interacts correctly with its database and messaging broker (Kafka) without requiring the rest of the microservices ecosystem.

- **Scope:** Kafka producers/consumers, JPA Repositories, Database transactions, Outbox event generation.
- **Frameworks:** Spring Boot Test, Testcontainers (PostgreSQL, Kafka).
- **Rules:**
  - True Postgres database is spun up in a Docker container.
  - True Kafka broker is spun up.
  - Tests verify that publishing to a topic properly invokes the `@KafkaListener` without failure.
  - The Outbox pattern is verified: asserting that an entity commit also emits an Outbox record.
- **Examples:**
  - `PaymentServiceIntegrationTest`

## 3. End-to-End Saga Tests
Given that operations span multiple services via event choreography and orchestration, the system relies on End-to-End Saga tests. These tests load multiple Spring contexts within the same test JVM, wired to the same Testcontainers.

- **Scope:** Complete distributed transaction flows, Saga Choreography, Saga Orchestration, Compensating Transactions.
- **Frameworks:** Spring Boot Test, Testcontainers, Awaitility (for eventual consistency checks).
- **Rules:**
  - `OrderService`, `PaymentService`, `InventoryService`, and `ShippingService` all run concurrently.
  - REST endpoints are hit as entry points.
  - Assertions are made continuously via polling (`Awaitility`) until the distributed system converges to a final state.
- **Scenarios Covered:**
  - **Happy Path:** `OrderCreated` -> `PaymentCompleted` -> `InventoryReserved` -> `ShipmentCreated`.
  - **Payment Failure:** Payment rejected due to insufficient balance -> `OrderCancelled`.
  - **Inventory Failure (1-hop compensation):** Inventory rejected due to missing stock -> `PaymentRefunded` -> `OrderCancelled`.
  - **Shipping Failure (2-hop compensation):** Invalid shipping address -> `InventoryReleased` & `PaymentRefunded` -> `OrderCancelled`.
- **Examples:**
  - `EndToEndSagaIntegrationTest` (Choreography mode)
  - `OrchestrationEndToEndSagaIntegrationTest` (Orchestration mode)

## 4. CQRS Read Model Tests
CQRS separates the write operations (Postgres) from read operations (Redis). Tests explicitly verify that write-side events propagate and hydrate the read-side accurately.

- **Scope:** Read Model Eventual Consistency.
- **Frameworks:** Testcontainers (Redis).
- **Rules:**
  - Perform write operations against primary DBs.
  - Validate state on CQRS read endpoint (`GET /orders/{id}/status`).
- **Examples:**
  - `CqrsIntegrationTest`: Asserts that `ReadModelUpdater` correctly consumes events and populates the Redis `OrderView`.

## 5. Chaos and Idempotency Tests
Distributed systems suffer from network partitions and delivery anomalies. Chaos tests intentionally introduce these anomalies to verify resilience mechanisms.

- **Scope:** Idempotency Guards, Out-of-Order Delivery Tolerance.
- **Frameworks:** Custom Kafka Producer scripts, JDBC checks.
- **Scenarios Covered:**
  - **Duplicate Delivery:** A payload (e.g. `PaymentCompletedV1`) is re-published manually to a topic. The system's `IdempotencyGuard` successfully detects the duplicate `eventId`, aborts processing, and guarantees the operation (like `CustomerBalance` deduction) only occurs exactly once.
  - **Out-of-order Delivery:** A downstream event (e.g. `ShipmentCreatedV1`) is injected *before* an upstream event (e.g. `PaymentCompletedV1`) has arrived. State transition guards ensure the order's state does not regress to a lower priority (e.g. `SHIPPED` dropping back down to `INVENTORY_PENDING`).
- **Examples:**
  - `ChaosIntegrationTest`

## 6. Continuous Integration (CI)
The test suite is fully integrated into a GitHub Actions pipeline (`.github/workflows/ci.yml`).
- Triggers on every push and pull request.
- Spins up `docker-compose.yml` for infrastructure (Postgres, Kafka, Redis).
- Runs `mvn clean verify` which executes all unit and integration tests automatically in isolation.
