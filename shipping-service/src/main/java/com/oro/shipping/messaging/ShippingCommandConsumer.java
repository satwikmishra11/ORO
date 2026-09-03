package com.oro.shipping.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.command.SagaReplyEnvelope;
import com.oro.common.command.shipping.ShipOrderCommandV1;
import com.oro.common.event.EventEnvelope;
import com.oro.idempotency.IdempotencyGuard;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.domain.OutboxStatus;
import com.oro.outbox.repository.OutboxEventRepository;
import com.oro.shipping.service.ShippingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class ShippingCommandConsumer {

    private final ObjectMapper objectMapper;
    private final ShippingService shippingService;
    private final OutboxEventRepository outboxEventRepository;
    private final IdempotencyGuard idempotencyGuard;

    @RetryableTopic(
            attempts = "5",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            autoCreateTopics = "false"
    )
    @KafkaListener(topics = "shipping.commands.v1", groupId = "shipping-service-command-group")
    public void consumeCommand(ConsumerRecord<String, String> record) {
        try {
            EventEnvelope<?> baseEnvelope = objectMapper.readValue(
                    record.value(), new TypeReference<EventEnvelope<Object>>() {}
            );

            UUID sagaId = UUID.fromString(baseEnvelope.aggregateId());
            UUID eventId = baseEnvelope.eventId();

            if ("ShipOrder".equals(baseEnvelope.eventType())) {
                if (!idempotencyGuard.tryClaim("shipping-service-orchestration", eventId)) {
                    log.info("Duplicate ShipOrder command {}, skipping", eventId);
                    return;
                }
                
                EventEnvelope<ShipOrderCommandV1> envelope = objectMapper.readValue(
                        record.value(), new TypeReference<>() {}
                );
                ShipOrderCommandV1 cmd = envelope.payload();
                
                boolean success = shippingService.processShipOrderCommandOrchestration(cmd.orderId(), cmd.shippingAddress());
                
                String replyType = success ? "ShipmentCreated" : "ShipmentFailed";
                emitReply(sagaId, replyType, null);
                
            } else {
                log.warn("Unknown command type: {}", baseEnvelope.eventType());
            }

        } catch (Exception e) {
            log.error("Error processing shipping command", e);
            throw new RuntimeException(e);
        }
    }

    private void emitReply(UUID sagaId, String replyType, Object payload) {
        SagaReplyEnvelope<Object> reply = SagaReplyEnvelope.create(sagaId, replyType, "1.0", payload);
        try {
            OutboxEvent outboxEvent = new OutboxEvent();
            outboxEvent.setAggregateType("SagaReply");
            outboxEvent.setAggregateId(sagaId.toString());
            outboxEvent.setEventType(replyType);
            outboxEvent.setPayload(objectMapper.writeValueAsString(reply));
            outboxEvent.setStatus(OutboxStatus.PENDING);
            outboxEvent.setTopic("saga.replies.v1");
            outboxEventRepository.save(outboxEvent);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize saga reply", e);
        }
    }
}
