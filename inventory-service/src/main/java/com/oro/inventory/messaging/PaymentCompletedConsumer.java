package com.oro.inventory.messaging;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.payment.PaymentCompletedV1;
import com.oro.idempotency.IdempotencyGuard;
import com.oro.inventory.service.InventoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentCompletedConsumer {

    private final ObjectMapper objectMapper;
    private final IdempotencyGuard idempotencyGuard;
    private final InventoryService inventoryService;

    @KafkaListener(topics = "payments.events.v1", groupId = "inventory-service-group")
    @Transactional
    public void consume(String message) {
        try {
            EventEnvelope<PaymentCompletedV1> envelope = objectMapper.readValue(message, new TypeReference<>() {});
            
            if (!"PaymentCompleted".equals(envelope.eventType())) {
                return;
            }
            
            if (!idempotencyGuard.tryClaim("inventory-service", envelope.eventId())) {
                log.info("Event {} already processed by inventory-service, skipping", envelope.eventId());
                return;
            }
            
            PaymentCompletedV1 payload = envelope.payload();
            log.info("Processing PaymentCompleted event for order {}", payload.orderId());
            
            inventoryService.processPaymentCompleted(payload.orderId());
            
        } catch (Exception e) {
            log.error("Error processing payment completed event", e);
            throw new RuntimeException("Failed to process event", e);
        }
    }
}
