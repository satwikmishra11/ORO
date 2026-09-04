package com.oro.payment.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.order.OrderCreatedV1;
import com.oro.payment.service.PaymentService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;

import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderCreatedConsumer {

    private final PaymentService paymentService;
    private final ObjectMapper objectMapper;

    @RetryableTopic(
            attempts = "5",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            autoCreateTopics = "false",
            dltTopicSuffix = "-dlq"
    )
    @KafkaListener(topics = "orders.events.v1", groupId = "payment-service-group")
    public void consume(String message) {
        log.info("payment-service received message on orders.events.v1: {}", message);
        try {
            EventEnvelope<OrderCreatedV1> envelope = objectMapper.readValue(
                    message,
                    new TypeReference<EventEnvelope<OrderCreatedV1>>() {}
            );

            log.info("Parsed eventType: {}", envelope.eventType());
            if ("OrderCreated".equals(envelope.eventType())) {
                OrderCreatedV1 event = envelope.payload();
                paymentService.processOrderCreated(
                        envelope.eventId(),
                        event.orderId(),
                        event.customerId(),
                        event.totalAmount()
                );
            }
        } catch (Exception e) {
            log.error("Failed to process OrderCreated event in payment-service", e);
        }
    }
}
