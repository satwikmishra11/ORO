package com.oro.inventory.messaging;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.order.OrderCreatedV1;
import com.oro.idempotency.IdempotencyGuard;
import com.oro.inventory.domain.InventoryOrderLine;
import com.oro.inventory.repository.InventoryOrderLineRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderCreatedConsumer {

    private final ObjectMapper objectMapper;
    private final IdempotencyGuard idempotencyGuard;
    private final InventoryOrderLineRepository inventoryOrderLineRepository;

    @RetryableTopic(
            attempts = "5",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            autoCreateTopics = "false",
            dltTopicSuffix = "-dlq"
    )
    @KafkaListener(topics = "orders.events.v1", groupId = "inventory-service-group")
    @Transactional
    public void consume(String message) {
        try {
            EventEnvelope<OrderCreatedV1> envelope = objectMapper.readValue(message, new TypeReference<>() {});
            
            if (!"OrderCreated".equals(envelope.eventType())) {
                return;
            }
            
            if (!idempotencyGuard.tryClaim("inventory-service", envelope.eventId())) {
                log.info("Event {} already processed by inventory-service, skipping", envelope.eventId());
                return;
            }
            
            OrderCreatedV1 payload = envelope.payload();
            log.info("Caching order lines for order {}", payload.orderId());
            
            List<InventoryOrderLine> lines = payload.items().stream()
                    .map(item -> InventoryOrderLine.builder()
                            .orderId(payload.orderId())
                            .productId(item.productId())
                            .quantity(item.quantity())
                            .build())
                    .collect(Collectors.toList());
                    
            inventoryOrderLineRepository.saveAll(lines);
            
        } catch (Exception e) {
            log.error("Error processing order created event", e);
            throw new RuntimeException("Failed to process event", e);
        }
    }
}
