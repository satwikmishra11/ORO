package com.oro.payment.messaging;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.idempotency.IdempotencyGuard;
import com.oro.payment.service.PaymentService;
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
public class CompensationConsumer {

    private final ObjectMapper objectMapper;
    private final IdempotencyGuard idempotencyGuard;
    private final PaymentService paymentService;

    @RetryableTopic(
            attempts = "5",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            autoCreateTopics = "false",
            dltTopicSuffix = "-dlq"
    )
    @KafkaListener(topics = "inventory.events.v1", groupId = "payment-service-group")
    @Transactional
    public void consume(ConsumerRecord<String, String> record) {
        log.info("payment-service received message on inventory.events.v1: {}", record.value());
        try {
            EventEnvelope<Map<String, Object>> envelope = objectMapper.readValue(
                    record.value(), new TypeReference<>() {}
            );

            String eventType = envelope.eventType();
            UUID eventId = envelope.eventId();
            
            if (!("InventoryFailed".equals(eventType) || "InventoryReleased".equals(eventType))) {
                return;
            }

            if (!idempotencyGuard.tryClaim("payment-service-compensation", eventId)) {
                log.info("Event {} already processed for compensation, skipping", eventId);
                return;
            }

            Object orderIdObj = envelope.payload().get("orderId");
            if (orderIdObj == null) {
                log.warn("Payload missing orderId for compensation: {}", envelope.payload());
                return;
            }
            UUID orderId = UUID.fromString(orderIdObj.toString());

            log.info("Processing {} for order {}", eventType, orderId);
            paymentService.refundPayment(orderId);
            
        } catch (Exception e) {
            log.error("Error processing compensation event", e);
            throw new RuntimeException("Failed to process compensation event", e);
        }
    }
}
