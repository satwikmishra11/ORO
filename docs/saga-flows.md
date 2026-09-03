# Saga Flows

This document details the choreography and compensation paths in the ORO event-driven architecture.

## Trigger & Compensation Table

| Trigger Event       | Service Action                                     | Success Event         | Failure Event       | Compensating Action |
|---------------------|----------------------------------------------------|-----------------------|---------------------|---------------------|
| `OrderCreated`      | `payment-service` validates funds and deducts      | `PaymentCompleted`    | `PaymentFailed`     | None (order transitions to `CANCELLED`) |
| `PaymentCompleted`  | `inventory-service` attempts to reserve stock      | `InventoryReserved`   | `InventoryFailed`   | `payment-service` refunds balance and emits `PaymentRefunded` |
| `InventoryReserved` | `shipping-service` packages and emits shipment     | `ShipmentCreated`     | `ShipmentFailed`    | 1) `inventory-service` releases stock (`InventoryReleased`)<br>2) `payment-service` refunds balance (`PaymentRefunded`) |

## Failure Injection Scenarios
1. **Payment Failure**: An order amount exceeds the available customer balance (e.g. >5000). The `PaymentFailed` event halts the saga immediately, resulting in `OrderStatus.CANCELLED`.
2. **Inventory Failure**: An order requests a quantity greater than available stock. The `InventoryFailed` event halts the saga, updates the Order status to `CANCELLED`, and triggers the `payment-service` to refund the previously deducted balance.
3. **Shipping Failure**: Simulated by supplying an address containing "INVALID". The `ShipmentFailed` event triggers `inventory-service` to release its stock reservation, which sequentially triggers `payment-service` to issue a refund. The Order is marked `CANCELLED`.
