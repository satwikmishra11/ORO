package com.oro.inventory.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.command.SagaReplyEnvelope;
import com.oro.common.command.inventory.ReleaseInventoryCommandV1;
import com.oro.common.command.inventory.ReserveInventoryCommandV1;
import com.oro.common.event.EventEnvelope;
import com.oro.idempotency.IdempotencyGuard;
import com.oro.inventory.service.InventoryService;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.domain.OutboxStatus;
import com.oro.outbox.repository.OutboxEventRepository;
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
public class InventoryCommandConsumer {

    private final ObjectMapper objectMapper;
    private final InventoryService inventoryService;
    private final OutboxEventRepository outboxEventRepository;
    private final IdempotencyGuard idempotencyGuard;

    @RetryableTopic(
            attempts = "5",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            autoCreateTopics = "false"
    )
    @KafkaListener(topics = "inventory.commands.v1", groupId = "inventory-service-command-group")
    public void consumeCommand(ConsumerRecord<String, String> record) {
        try {
            EventEnvelope<?> baseEnvelope = objectMapper.readValue(
                    record.value(), new TypeReference<EventEnvelope<Object>>() {}
            );

            UUID sagaId = UUID.fromString(baseEnvelope.aggregateId());
            UUID eventId = baseEnvelope.eventId();

            if ("ReserveInventory".equals(baseEnvelope.eventType())) {
                if (!idempotencyGuard.tryClaim("inventory-service-orchestration-reserve", eventId)) {
                    log.info("Duplicate ReserveInventory command {}, skipping", eventId);
                    return;
                }
                
                EventEnvelope<ReserveInventoryCommandV1> envelope = objectMapper.readValue(
                        record.value(), new TypeReference<>() {}
                );
                ReserveInventoryCommandV1 cmd = envelope.payload();
                
                boolean success = inventoryService.processReserveCommandOrchestration(cmd);
                
                String replyType = success ? "InventoryReserved" : "InventoryFailed";
                emitReply(sagaId, replyType, null);
                
            } else if ("ReleaseInventory".equals(baseEnvelope.eventType())) {
                if (!idempotencyGuard.tryClaim("inventory-service-orchestration-release", eventId)) {
                    log.info("Duplicate ReleaseInventory command {}, skipping", eventId);
                    return;
                }
                
                EventEnvelope<ReleaseInventoryCommandV1> envelope = objectMapper.readValue(
                        record.value(), new TypeReference<>() {}
                );
                ReleaseInventoryCommandV1 cmd = envelope.payload();
                
                inventoryService.processReleaseCommandOrchestration(cmd);
                
                emitReply(sagaId, "InventoryReleased", null);
            } else {
                log.warn("Unknown command type: {}", baseEnvelope.eventType());
            }

        } catch (Exception e) {
            log.error("Error processing inventory command", e);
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
