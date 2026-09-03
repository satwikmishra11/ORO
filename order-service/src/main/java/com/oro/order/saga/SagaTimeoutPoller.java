package com.oro.order.saga;

import com.oro.common.command.inventory.ReleaseInventoryCommandV1;
import com.oro.common.command.payment.RefundPaymentCommandV1;
import com.oro.common.event.EventEnvelope;
import com.oro.order.domain.Order;
import com.oro.order.domain.OrderStatus;
import com.oro.order.repository.OrderRepository;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.domain.OutboxStatus;
import com.oro.outbox.repository.OutboxEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

@Component
@RequiredArgsConstructor
@Slf4j
public class SagaTimeoutPoller {

    private final SagaInstanceRepository sagaInstanceRepository;
    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final SagaLogRepository sagaLogRepository;
    private final ObjectMapper objectMapper;

    @Value("${saga.timeout.seconds:30}")
    private long timeoutSeconds;

    @Scheduled(fixedDelay = 5000)
    @Transactional
    public void pollForTimeouts() {
        // Find sagas in PENDING state where updated_at or created_at is older than timeout
        Instant threshold = Instant.now().minus(timeoutSeconds, ChronoUnit.SECONDS);
        
        List<SagaInstance> allSagas = sagaInstanceRepository.findAll();
        for (SagaInstance saga : allSagas) {
            if (saga.getStatus() == SagaStatus.PENDING) {
                Instant lastModified = saga.getUpdatedAt() != null ? saga.getUpdatedAt() : saga.getCreatedAt();
                if (lastModified.isBefore(threshold)) {
                    handleTimeout(saga);
                }
            }
        }
    }

    private void handleTimeout(SagaInstance saga) {
        log.warn("Saga {} timed out at step {}. Triggering compensation.", saga.getSagaId(), saga.getCurrentStep());
        saga.setStatus(SagaStatus.TIMED_OUT);
        
        Order order = orderRepository.findById(saga.getOrderId()).orElseThrow();
        
        // Decide compensation based on current step
        switch (saga.getCurrentStep()) {
            case PROCESS_PAYMENT:
                // Payment timed out, just fail the order. No compensation needed.
                saga.setStatus(SagaStatus.FAILED);
                order.setStatus(OrderStatus.CANCELLED);
                logSagaAction(saga.getSagaId(), "SAGA_TIMED_OUT", "Failed at PROCESS_PAYMENT");
                break;
            case RESERVE_INVENTORY:
                // Inventory timed out. We must refund the payment.
                saga.setStatus(SagaStatus.COMPENSATING);
                saga.setCurrentStep(SagaStep.COMPENSATE_PAYMENT);
                RefundPaymentCommandV1 refundCmd = new RefundPaymentCommandV1(order.getId(), order.getCustomerId(), order.getTotalAmount(), "SagaTimeout");
                EventEnvelope<RefundPaymentCommandV1> refundEnvelope = EventEnvelope.create("RefundPayment", saga.getSagaId().toString(), "1.0", refundCmd);
                emitCommand(saga, "RefundPayment", refundEnvelope);
                logSagaAction(saga.getSagaId(), "SAGA_TIMED_OUT", "Failed at RESERVE_INVENTORY, starting compensation");
                break;
            case SHIP_ORDER:
                // Shipping timed out. Must release inventory and refund payment.
                saga.setStatus(SagaStatus.COMPENSATING);
                saga.setCurrentStep(SagaStep.COMPENSATE_INVENTORY);
                ReleaseInventoryCommandV1 releaseCmd = new ReleaseInventoryCommandV1(order.getId());
                EventEnvelope<ReleaseInventoryCommandV1> releaseEnvelope = EventEnvelope.create("ReleaseInventory", saga.getSagaId().toString(), "1.0", releaseCmd);
                emitCommand(saga, "ReleaseInventory", releaseEnvelope);
                logSagaAction(saga.getSagaId(), "SAGA_TIMED_OUT", "Failed at SHIP_ORDER, starting compensation");
                break;
            default:
                log.warn("Saga {} timed out in unexpected step {}", saga.getSagaId(), saga.getCurrentStep());
                break;
        }

        saga.setUpdatedAt(Instant.now());
        sagaInstanceRepository.save(saga);
        orderRepository.save(order);
    }
    
    private void emitCommand(SagaInstance saga, String commandType, EventEnvelope<?> envelope) {
        String topic = getCommandTopic(commandType);
        try {
            String payload = objectMapper.writeValueAsString(envelope);
            OutboxEvent outboxEvent = new OutboxEvent();
            outboxEvent.setAggregateType("Saga");
            outboxEvent.setAggregateId(saga.getSagaId().toString());
            outboxEvent.setEventType(commandType);
            outboxEvent.setPayload(payload);
            outboxEvent.setStatus(OutboxStatus.PENDING);
            outboxEvent.setTopic(topic);
            outboxEventRepository.save(outboxEvent);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize command", e);
        }
    }

    private String getCommandTopic(String commandType) {
        return switch (commandType) {
            case "RefundPayment" -> "payment.commands.v1";
            case "ReleaseInventory" -> "inventory.commands.v1";
            default -> throw new IllegalArgumentException("Unknown command type: " + commandType);
        };
    }

    private void logSagaAction(java.util.UUID sagaId, String eventType, Object payloadObj) {
        try {
            String payload = objectMapper.writeValueAsString(payloadObj);
            SagaLog logEntry = SagaLog.builder()
                    .id(java.util.UUID.randomUUID())
                    .sagaId(sagaId)
                    .eventType(eventType)
                    .payload(payload)
                    .timestamp(Instant.now())
                    .build();
            sagaLogRepository.save(logEntry);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize saga log payload", e);
        }
    }
}
