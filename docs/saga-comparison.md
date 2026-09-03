# Saga Pattern Comparison: Choreography vs Orchestration in ORO

The ORO system implements both **Choreography** and **Orchestration** based saga patterns for distributed transactions across the Order, Payment, Inventory, and Shipping microservices.

## 1. Architecture Overview

### Choreography (Default)
In this mode, there is no central coordinator. Services listen to domain events emitted by other services and react accordingly, emitting their own events when done.

- **Trigger:** `POST /orders` creates an `Order` and emits `OrderCreatedV1`.
- **Flow:**
  - `PaymentService` listens to `OrderCreatedV1`, processes payment, and emits `PaymentCompletedV1` (or `PaymentFailedV1`).
  - `InventoryService` listens to `PaymentCompletedV1`, reserves stock, and emits `InventoryReservedV1` (or `InventoryFailedV1`).
  - `ShippingService` listens to `InventoryReservedV1`, ships the order, and emits `ShipmentCreatedV1` (or `ShipmentFailedV1`).
- **Compensation:**
  - If `InventoryService` fails, it emits `InventoryFailedV1`. `PaymentService` listens to this and refunds the payment.
  - If `ShippingService` fails, it emits `ShipmentFailedV1`. Both `InventoryService` (to release stock) and `PaymentService` (to refund) listen to this and compensate.

### Orchestration (Configured via `saga.mode=ORCHESTRATION`)
In this mode, a central `SagaOrchestrator` in the `order-service` controls the flow by sending explicit commands to participating services and waiting for replies.

- **Trigger:** `POST /orders` creates an `Order`, initializes a `SagaInstance`, and emits a `ProcessPaymentCommandV1`.
- **Flow:**
  - `SagaOrchestrator` sends commands to specific topics: `payment.commands.v1`, `inventory.commands.v1`, `shipping.commands.v1`.
  - Participating services consume commands, execute logic, and send generic `SagaReplyEnvelope` back to a shared `saga.replies.v1` topic.
  - `SagaOrchestrator` consumes replies and drives a State Machine forward (e.g. `PAYMENT_PENDING` -> `INVENTORY_PENDING`).
- **Compensation:**
  - If a failure reply is received (e.g. `InventoryFailed`), the orchestrator explicitly sends compensation commands (e.g., `RefundPaymentCommandV1`) in reverse order.
  - The orchestrator maintains the overall state of the saga in `saga_instances` and logs each transition in `saga_logs`.

## 2. Shared Infrastructure

To minimize code duplication, both patterns share the same core infrastructure:
- **Transactional Outbox:** Guaranteed at-least-once delivery of events/commands/replies using `common-outbox-starter`.
- **Idempotency Guard:** `common-idempotency-starter` ensures that both event consumers (choreography) and command consumers (orchestration) handle duplicates safely using `INSERT ON CONFLICT DO NOTHING`.
- **Core Business Logic:** The actual execution of payment deduction, inventory reservation, and shipping logic resides in shared `@Transactional` methods called by both the event consumer and the command consumer.

## 3. Comparison

| Feature | Choreography | Orchestration |
| :--- | :--- | :--- |
| **Coupling** | Loose. Services only know about the domain events they care about. | Higher. The orchestrator must know the entire workflow and command structures. |
| **Complexity** | Simple for short workflows (2-3 steps). Becomes difficult to understand the "big picture" for complex flows. | Centralized logic makes the overall workflow easy to understand and monitor. |
| **State Tracking** | Implicit. You have to query multiple databases to piece together the state of an order. | Explicit. The `saga_instances` and `saga_logs` tables provide a single pane of glass for saga status. |
| **Timeouts** | Hard to implement. If a service goes down silently, the saga hangs indefinitely. | Easy. The orchestrator runs a `SagaTimeoutPoller` to transition hanging sagas to `TIMED_OUT` and initiate compensation. |
| **New Steps** | Requires modifying downstream services to listen to new events. | Requires modifying the orchestrator's state machine and adding new commands. |

## 4. Timeout Handling (Orchestration Only)
A dedicated `SagaTimeoutPoller` runs in the background. It finds `SagaInstance` records that have not been updated within a specified timeout threshold (e.g., 30 seconds) and marks them as `TIMED_OUT`. The orchestrator then automatically issues compensation commands for all successfully completed steps.
