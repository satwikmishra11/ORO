package com.oro.payment.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.command.SagaReplyEnvelope;
import com.oro.common.command.payment.ProcessPaymentCommandV1;
import com.oro.common.command.payment.RefundPaymentCommandV1;
import com.oro.common.event.EventEnvelope;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.domain.OutboxStatus;
import com.oro.outbox.repository.OutboxEventRepository;
import com.oro.payment.service.PaymentService;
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
public class PaymentCommandConsumer {

    private final ObjectMapper objectMapper;
    private final PaymentService paymentService;
    private final OutboxEventRepository outboxEventRepository;

    @RetryableTopic(
            attempts = "5",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            autoCreateTopics = "false"
    )
    @KafkaListener(topics = "payment.commands.v1", groupId = "payment-service-command-group")
    public void consumeCommand(ConsumerRecord<String, String> record) {
        try {
            EventEnvelope<?> baseEnvelope = objectMapper.readValue(
                    record.value(), new TypeReference<EventEnvelope<Object>>() {}
            );

            UUID sagaId = UUID.fromString(baseEnvelope.aggregateId());

            if ("ProcessPayment".equals(baseEnvelope.eventType())) {
                EventEnvelope<ProcessPaymentCommandV1> envelope = objectMapper.readValue(
                        record.value(), new TypeReference<>() {}
                );
                ProcessPaymentCommandV1 cmd = envelope.payload();
                
                boolean success = paymentService.processOrderCreatedOrchestration(
                        envelope.eventId(), cmd.orderId(), cmd.customerId(), cmd.amount()
                );
                
                String replyType = success ? "PaymentCompleted" : "PaymentFailed";
                emitReply(sagaId, replyType, null);
                
            } else if ("RefundPayment".equals(baseEnvelope.eventType())) {
                EventEnvelope<RefundPaymentCommandV1> envelope = objectMapper.readValue(
                        record.value(), new TypeReference<>() {}
                );
                RefundPaymentCommandV1 cmd = envelope.payload();
                
                paymentService.refundPaymentOrchestration(
                        envelope.eventId(), cmd.orderId()
                );
                
                emitReply(sagaId, "PaymentRefunded", null);
            } else {
                log.warn("Unknown command type: {}", baseEnvelope.eventType());
            }

        } catch (Exception e) {
            log.error("Error processing payment command", e);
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
