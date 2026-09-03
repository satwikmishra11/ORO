package com.oro.order.saga;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.command.SagaReplyEnvelope;
import com.oro.idempotency.IdempotencyGuard;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class SagaReplyConsumer {

    private final ObjectMapper objectMapper;
    private final IdempotencyGuard idempotencyGuard;
    private final SagaOrchestrator sagaOrchestrator;

    @RetryableTopic(
            attempts = "5",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            autoCreateTopics = "false"
    )
    @KafkaListener(topics = "saga.replies.v1", groupId = "order-saga-orchestrator-group")
    public void consume(ConsumerRecord<String, String> record) {
        try {
            SagaReplyEnvelope<Object> envelope = objectMapper.readValue(
                    record.value(), new TypeReference<>() {}
            );

            // Use the original eventId (or in this case, a unique combination of sagaId and replyType) as idempotency key.
            // A single step might reply multiple times if it was retried.
            // But wait, SagaReplyEnvelope has no eventId. 
            // We can use a hash of the payload or just a unique id we generate, but actually the reply itself 
            // should have a unique ID if it wants to be idempotent.
            // Since we didn't add eventId to SagaReplyEnvelope, let's use sagaId + replyType + timestamp hash.
            // Better yet, the orchestrator is naturally idempotent if the state hasn't changed.
            // But let's add idempotency guard on the consumer.
            String idempotencyKey = envelope.sagaId().toString() + "-" + envelope.replyType();
            
            if (!idempotencyGuard.tryClaim("saga-orchestrator-" + envelope.replyType(), 
                    java.util.UUID.nameUUIDFromBytes(idempotencyKey.getBytes()))) {
                log.info("Reply {} for saga {} already processed. Skipping.", envelope.replyType(), envelope.sagaId());
                return;
            }

            sagaOrchestrator.handleReply(envelope);

        } catch (Exception e) {
            log.error("Error processing saga reply", e);
            throw new RuntimeException(e);
        }
    }
}
