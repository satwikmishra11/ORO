# ORO Event Catalog

This document defines the overarching event-driven integration strategy and event taxonomy across all microservices in the ORO architecture.

## Topic Naming Convention

All integration events are produced to and consumed from topics adhering to the following structure:

`{domain}.events.v{n}`

- `{domain}`: The bounded context or aggregate root domain (e.g., `orders`, `payments`, `inventory`, `shipping`).
- `events`: Indicates this is a stream of domain events (facts about what occurred).
- `v{n}`: The schema major version to allow for future breaking changes without disrupting existing consumers (e.g., `v1`).

**Examples**:
- `orders.events.v1`
- `payments.events.v1`
- `inventory.events.v1`

## Partitioning Strategy

Kafka guarantees ordered delivery of messages *per partition*. To ensure that events pertaining to the exact same entity are processed in the strict order they were created, we must use a deterministic partition key.

- **Partition Key**: `aggregateId` (e.g., the `orderId` or `paymentId`).
- **Why**: When `orders.events.v1` receives `OrderCreated`, `PaymentPending`, and `Shipped` events for `orderId=123`, Kafka will hash `123` and route all these events to the exact same partition. Thus, consumers will always read them in the correct sequential order.

## Shared Event Envelopes

Every event published to the topics MUST be serialized as an `EventEnvelope<T>` JSON payload.
This pattern ensures a uniform metadata structure across the organization.

```json
{
  "eventId": "d290f1ee-6c54-4b01-90e6-d701748f0851", 
  "eventType": "OrderCreated",
  "aggregateId": "50cef883-4e91-4db7-b587-ec37293c69a2",
  "occurredAt": "2026-09-01T10:30:00Z",
  "version": "v1",
  "payload": { ... }
}
```

> [!TIP]
> **Idempotency**: Downstream consumers MUST use the `eventId` to perform idempotency checks, ensuring they do not process the same logical event twice during a consumer retry loop!

## Event Schema Definitions

*Defined as Java 21 Records in the `common-event-schemas` module.*

### `OrderCreatedV1`
- **Source**: `order-service`
- **Topic**: `orders.events.v1`
- **Trigger**: Emitted immediately after a customer successfully places an order.

### `PaymentCompletedV1`
- **Source**: `payment-service`
- **Topic**: `payments.events.v1`
- **Trigger**: Emitted when a payment gateway successfully charges the customer.

### `InventoryReservedV1`
- **Source**: `inventory-service`
- **Topic**: `inventory.events.v1`
- **Trigger**: Emitted when products are successfully allocated for a pending order.

### `ShipmentCreatedV1`
- **Source**: `shipping-service`
- **Topic**: `shipping.events.v1`
- **Trigger**: Emitted when physical shipment tracking information is generated.
