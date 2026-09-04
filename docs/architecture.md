# ORO Architecture

## Overview

ORO is a highly distributed event-driven e-commerce backend built on Spring Boot 3.x, Java 21, Kafka, Postgres 16, and Redis. It demonstrates advanced patterns in microservice architectures, specifically focusing on data consistency, idempotency, and saga patterns across distributed boundaries.

```mermaid
graph TD
    Client([Client]) --> |HTTP POST /orders| API_Gateway(API Gateway)
    API_Gateway --> OrderService[Order Service]
    
    subgraph Order Domain
        OrderService --> |Writes| OrderDB[(Order DB)]
        OrderService --> |Reads| Redis[(Redis CQRS View)]
    end
    
    subgraph Event Backbone
        Kafka((Kafka Broker))
    end
    
    OrderService -.-> |Produces events/commands| Kafka
    
    subgraph Payment Domain
        Kafka -.-> PaymentConsumer
        PaymentConsumer --> PaymentService[Payment Service]
        PaymentService --> |Writes| PaymentDB[(Payment DB)]
        PaymentService -.-> |Produces replies/events| Kafka
    end
    
    subgraph Inventory Domain
        Kafka -.-> InventoryConsumer
        InventoryConsumer --> InventoryService[Inventory Service]
        InventoryService --> |Writes| InventoryDB[(Inventory DB)]
        InventoryService -.-> |Produces replies/events| Kafka
    end
    
    subgraph Shipping Domain
        Kafka -.-> ShippingConsumer
        ShippingConsumer --> ShippingService[Shipping Service]
        ShippingService --> |Writes| ShippingDB[(Shipping DB)]
        ShippingService -.-> |Produces replies/events| Kafka
    end

    Kafka -.-> |Consumes all topics| ReadModelUpdater[Read Model Updater]
    ReadModelUpdater --> |Updates| Redis
```

## System Components

1. **Order Service:** Entry point for order creation. Manages the Saga (both Choreography and Orchestration modes) and serves the CQRS read model endpoint `GET /orders/{id}/status`.
2. **Payment Service:** Responsible for managing customer balances. Deducts and refunds balances.
3. **Inventory Service:** Responsible for managing product stock. Uses pessimistic locking to prevent concurrency anomalies.
4. **Shipping Service:** Responsible for fulfilling and shipping orders. Simulates shipping delays and failures based on address rules.

## Event Catalog

The system relies on a set of core domain events to communicate state transitions asynchronously across services.

| Event Type | Topic | Payload Summary | Producer | Consumers |
|------------|-------|-----------------|----------|-----------|
| `OrderCreatedV1` | `orders.events.v1` | `orderId, customerId, totalAmount, items[]` | Order Service | Payment Service, Read Model |
| `PaymentCompletedV1` | `payments.events.v1` | `orderId, paymentId` | Payment Service | Inventory Service, Order Service, Read Model |
| `PaymentFailedV1` | `payments.events.v1` | `orderId, reason` | Payment Service | Order Service, Read Model |
| `PaymentRefundedV1` | `payments.events.v1` | `orderId, paymentId` | Payment Service | Read Model |
| `InventoryReserved` | `inventory.events.v1` | `orderId` | Inventory Service | Shipping Service, Order Service, Read Model |
| `InventoryFailed` | `inventory.events.v1` | `orderId, reason` | Inventory Service | Payment Service (for refund), Order Service, Read Model |
| `InventoryReleased` | `inventory.events.v1` | `orderId` | Inventory Service | Read Model |
| `ShipmentCreated` | `shipping.events.v1` | `orderId, trackingId` | Shipping Service | Order Service, Read Model |
| `ShipmentFailed` | `shipping.events.v1` | `orderId, reason` | Shipping Service | Inventory Service (for release), Order Service, Read Model |

---

## Architectural Decision Records (ADR)

### ADR 001: Transactional Outbox Pattern for Guaranteed Event Delivery
**Context:** When a service commits a local transaction (e.g. creating an order) and then attempts to publish a Kafka event, there is a risk of a dual-write failure. The DB commit might succeed but the Kafka publish could fail, leaving the system in an inconsistent state.
**Decision:** We implemented the Transactional Outbox pattern. Domain updates and outgoing events are saved to the local Postgres database (`outbox_events` table) within the same ACID transaction. A separate asynchronous relay process (`OutboxRelay`) polls the outbox and publishes to Kafka.
**Consequences:** Guarantees at-least-once delivery. However, it introduces latency between local commit and event publish (dependent on the polling interval), and mandates that downstream consumers are idempotent.

### ADR 002: Exactly-Once Processing via Idempotency Guards
**Context:** The Outbox pattern and Kafka's at-least-once delivery semantics mean that a single business event might be delivered to a consumer multiple times (e.g. due to retries).
**Decision:** We implemented a generic `IdempotencyGuard` that stores processed `eventId`s in a `processed_events` table for each specific consumer group. Before a consumer processes an event, it attempts to insert a record into this table. If a unique constraint violation occurs, the event is identified as a duplicate and safely discarded.
**Consequences:** Ensures exactly-once business processing. Requires database storage for tracking IDs and increases database writes slightly.

### ADR 003: Dual-Mode Saga Implementation (Choreography & Orchestration)
**Context:** Long-running distributed transactions (Sagas) can be implemented via event choreography (decentralized) or orchestration (centralized manager).
**Decision:** We implemented both, toggleable via a runtime property `saga.mode`. 
- In **Choreography**, services react to domain events from other services (e.g. `PaymentService` listens to `OrderCreatedV1`).
- In **Orchestration**, `OrderService` starts a `SagaInstance` state machine and issues explicit imperative commands (e.g. `ShipOrderCommand`) on dedicated command topics, while listening for explicit replies.
**Consequences:** Proves flexibility of the system. Choreography is simpler for fewer steps but harder to trace. Orchestration provides a centralized view of the transaction and explicit timeout controls, but introduces a potential single point of failure and higher coupling.
