package com.oro.order.messaging;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.idempotency.IdempotencyGuard;
import com.oro.order.domain.Order;
import com.oro.order.domain.OrderStatus;
import com.oro.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class SagaStatusConsumer {

    private final ObjectMapper objectMapper;
    private final IdempotencyGuard idempotencyGuard;
    private final OrderRepository orderRepository;

    @RetryableTopic(
            attempts = "5",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            autoCreateTopics = "false",
            dltTopicSuffix = "-dlq"
    )
    @KafkaListener(topics = {"payments.events.v1", "inventory.events.v1", "shipping.events.v1"}, groupId = "order-saga-group")
    @Transactional
    public void consume(ConsumerRecord<String, String> record) {
        try {
            // Read as a generic map first to extract event type without knowing the payload structure upfront
            EventEnvelope<Map<String, Object>> envelope = objectMapper.readValue(
                    record.value(), new TypeReference<>() {}
            );

            String eventType = envelope.eventType();
            UUID eventId = envelope.eventId();
            
            // Only care about certain events
            if (!isSagaEvent(eventType)) {
                return;
            }

            if (!idempotencyGuard.tryClaim("order-saga-" + eventType, eventId)) {
                log.info("Event {} already processed by order-saga. Skipping.", eventId);
                return;
            }

            // The payload has orderId inside it. For some events it's orderId. We extract it from Map.
            Object orderIdObj = envelope.payload().get("orderId");
            if (orderIdObj == null) {
                log.warn("Payload missing orderId: {}", envelope.payload());
                return;
            }
            UUID orderId = UUID.fromString(orderIdObj.toString());

            Order order = orderRepository.findById(orderId).orElse(null);
            if (order == null) {
                log.warn("Order {} not found for event {}", orderId, eventType);
                return;
            }

            updateOrderStatus(order, eventType);
            orderRepository.save(order);

        } catch (Exception e) {
            log.error("Error processing saga status event", e);
            throw new RuntimeException(e);
        }
    }

    private boolean isSagaEvent(String eventType) {
        return switch (eventType) {
            case "PaymentCompleted", "PaymentFailed", "InventoryReserved", "InventoryFailed", "ShipmentCreated", "ShipmentFailed" -> true;
            default -> false;
        };
    }

    private void updateOrderStatus(Order order, String eventType) {
        switch (eventType) {
            case "PaymentCompleted":
                order.setStatus(OrderStatus.INVENTORY_PENDING);
                break;
            case "PaymentFailed", "InventoryFailed", "ShipmentFailed":
                order.setStatus(OrderStatus.CANCELLED);
                break;
            case "ShipmentCreated":
                order.setStatus(OrderStatus.SHIPPED);
                break;
            case "InventoryReserved":
                // the prompt said InventoryReservedV1 -> SHIPPED as an example, but we map ShipmentCreated to SHIPPED.
                // We'll just leave it or transition to a non-existent state. 
                // Let's do nothing on InventoryReserved since ShipmentCreated will come later and make it SHIPPED.
                log.info("Inventory reserved for order {}, waiting for shipment", order.getId());
                break;
            default:
                log.warn("Unknown event type for saga: {}", eventType);
        }
        log.info("Order {} transitioned to status {} after event {}", order.getId(), order.getStatus(), eventType);
    }
}
