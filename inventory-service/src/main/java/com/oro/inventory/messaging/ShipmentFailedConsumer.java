package com.oro.inventory.messaging;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.shipping.ShipmentFailedV1;
import com.oro.idempotency.IdempotencyGuard;
import com.oro.inventory.service.InventoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@RequiredArgsConstructor
@Slf4j
public class ShipmentFailedConsumer {

    private final ObjectMapper objectMapper;
    private final IdempotencyGuard idempotencyGuard;
    private final InventoryService inventoryService;

    @RetryableTopic(
            attempts = "5",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            autoCreateTopics = "false",
            dltTopicSuffix = "-dlq"
    )
    @KafkaListener(topics = "shipping.events.v1", groupId = "inventory-service-group")
    @Transactional
    public void consume(String message) {
        log.info("inventory-service received message on shipping.events.v1: {}", message);
        try {
            EventEnvelope<ShipmentFailedV1> envelope = objectMapper.readValue(message, new TypeReference<>() {});
            log.info("Parsed envelope eventType: '{}'", envelope.eventType());
            
            if (!"ShipmentFailed".equals(envelope.eventType())) {
                return;
            }
            
            if (!idempotencyGuard.tryClaim("inventory-service", envelope.eventId())) {
                log.info("Event {} already processed by inventory-service, skipping", envelope.eventId());
                return;
            }
            
            ShipmentFailedV1 payload = envelope.payload();
            log.info("Processing ShipmentFailed event for order {}", payload.orderId());
            
            inventoryService.releaseReservation(payload.orderId());
            log.info("Successfully released inventory reservation for order {}", payload.orderId());
            
        } catch (Exception e) {
            log.error("Error processing shipment failed event", e);
            throw new RuntimeException("Failed to process event", e);
        }
    }
}
