package com.oro.order.cqrs;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.inventory.InventoryFailedV1;
import com.oro.common.event.order.OrderCreatedV1;
import com.oro.common.event.payment.PaymentFailedV1;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Optional;

@Component
@RequiredArgsConstructor
@Slf4j
public class ReadModelUpdater {

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private static final String KEY_PREFIX = "order-view:";

    @RetryableTopic(
            attempts = "5",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            autoCreateTopics = "false",
            dltTopicSuffix = "-dlq"
    )
    @KafkaListener(topics = {
            "orders.events.v1",
            "payments.events.v1",
            "inventory.events.v1",
            "shipping.events.v1"
    }, groupId = "order-service-read-model-group")
    public void consumeEvent(String message) {
        try {
            EventEnvelope<?> baseEnvelope = objectMapper.readValue(
                    message, new TypeReference<EventEnvelope<Object>>() {}
            );

            String eventType = baseEnvelope.eventType();
            String orderIdStr = baseEnvelope.aggregateId();
            String redisKey = KEY_PREFIX + orderIdStr;

            log.info("ReadModelUpdater received {} for order {}", eventType, orderIdStr);

            OrderView view;

            // Fetch existing view if not OrderCreated
            if ("OrderCreated".equals(eventType)) {
                EventEnvelope<OrderCreatedV1> envelope = objectMapper.readValue(message, new TypeReference<>() {});
                OrderCreatedV1 payload = envelope.payload();
                
                view = new OrderView();
                view.setOrderId(payload.orderId());
                view.setCustomerId(payload.customerId());
                view.setTotalAmount(payload.totalAmount());
                view.setStatus("CREATED");
                
                view.setItems(payload.items().stream()
                        .map(i -> OrderView.OrderItemView.builder()
                                .productId(i.productId())
                                .quantity(i.quantity())
                                .unitPrice(i.unitPrice())
                                .build())
                        .toList());
                        
                view.setTimeline(new ArrayList<>());
            } else {
                String json = redisTemplate.opsForValue().get(redisKey);
                if (json == null) {
                    log.warn("Received {} for order {}, but OrderView not found in Redis. Skipping.", eventType, orderIdStr);
                    // Depending on ordering guarantees, we might want to throw to retry
                    // if events arrive out of order. For now, we throw so @RetryableTopic can retry.
                    throw new RuntimeException("OrderView not found in Redis for order " + orderIdStr);
                }
                view = objectMapper.readValue(json, OrderView.class);
            }

            // Update status based on event type
            String newStatus = view.getStatus();
            switch (eventType) {
                case "PaymentCompletedV1" -> newStatus = "INVENTORY_PENDING";
                case "PaymentFailed", "InventoryFailed", "ShipmentFailed", "PaymentRefundedV1", "InventoryReleased" -> newStatus = "CANCELLED";
                case "InventoryReserved" -> newStatus = "SHIPPED"; 
                case "ShipmentCreated" -> newStatus = "COMPLETED";
            }
            
            if (getStatePriority(newStatus) > getStatePriority(view.getStatus())) {
                view.setStatus(newStatus);
            }

            // Append to timeline
            view.getTimeline().add(OrderView.TimelineEvent.builder()
                    .step(eventType)
                    .timestamp(Instant.now())
                    .build());
            view.setLastUpdated(Instant.now());

            // Save back
            redisTemplate.opsForValue().set(redisKey, objectMapper.writeValueAsString(view));

        } catch (Exception e) {
            log.error("Failed to process event for read model", e);
            throw new RuntimeException(e);
        }
    }

    private int getStatePriority(String status) {
        if (status == null) return -1;
        return switch (status) {
            case "CREATED" -> 0;
            case "PAYMENT_PENDING" -> 1;
            case "INVENTORY_PENDING" -> 2;
            case "SHIPPED" -> 3;
            case "COMPLETED" -> 4;
            case "PAYMENT_FAILED", "INVENTORY_FAILED", "CANCELLED" -> 100;
            default -> -1;
        };
    }
}
