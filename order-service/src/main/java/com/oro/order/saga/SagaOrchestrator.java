package com.oro.order.saga;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.command.SagaReplyEnvelope;
import com.oro.common.command.inventory.ReserveInventoryCommandV1;
import com.oro.common.command.inventory.ReleaseInventoryCommandV1;
import com.oro.common.command.payment.ProcessPaymentCommandV1;
import com.oro.common.command.payment.RefundPaymentCommandV1;
import com.oro.common.command.shipping.ShipOrderCommandV1;
import com.oro.common.event.EventEnvelope;
import com.oro.order.domain.Order;
import com.oro.order.domain.OrderStatus;
import com.oro.order.repository.OrderRepository;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.domain.OutboxStatus;
import com.oro.outbox.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class SagaOrchestrator {

    private final SagaInstanceRepository sagaInstanceRepository;
    private final SagaLogRepository sagaLogRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final OrderRepository orderRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public void startSaga(Order order) {
        UUID sagaId = UUID.randomUUID();
        SagaInstance saga = SagaInstance.builder()
                .sagaId(sagaId)
                .orderId(order.getId())
                .currentStep(SagaStep.PROCESS_PAYMENT)
                .status(SagaStatus.PENDING)
                .createdAt(Instant.now())
                .build();
        sagaInstanceRepository.save(saga);

        ProcessPaymentCommandV1 cmd = new ProcessPaymentCommandV1(order.getId(), order.getCustomerId(), order.getTotalAmount());
        EventEnvelope<ProcessPaymentCommandV1> envelope = EventEnvelope.create("ProcessPayment", sagaId.toString(), "1.0", cmd);
        
        logSagaAction(sagaId, "SAGA_STARTED", cmd);
        emitCommand(sagaId, "ProcessPayment", envelope);
    }

    @Transactional
    public void handleReply(SagaReplyEnvelope<?> reply) {
        UUID sagaId = reply.sagaId();
        SagaInstance saga = sagaInstanceRepository.findById(sagaId).orElse(null);
        if (saga == null) {
            log.warn("Saga {} not found for reply {}", sagaId, reply.replyType());
            return;
        }

        if (saga.getStatus() != SagaStatus.PENDING && saga.getStatus() != SagaStatus.COMPENSATING) {
            log.warn("Saga {} is in status {}, ignoring reply {}", sagaId, saga.getStatus(), reply.replyType());
            return;
        }

        logSagaAction(sagaId, reply.replyType(), reply.payload());
        Order order = orderRepository.findById(saga.getOrderId()).orElseThrow();

        try {
            switch (saga.getCurrentStep()) {
                case PROCESS_PAYMENT:
                    if (reply.replyType().equals("PaymentCompleted")) {
                        saga.setCurrentStep(SagaStep.RESERVE_INVENTORY);
                        order.setStatus(OrderStatus.INVENTORY_PENDING);
                        
                        ReserveInventoryCommandV1.OrderItem[] items = order.getItems().stream()
                                .map(i -> new ReserveInventoryCommandV1.OrderItem(i.getProductId(), i.getQuantity(), i.getUnitPrice()))
                                .toArray(ReserveInventoryCommandV1.OrderItem[]::new);
                        ReserveInventoryCommandV1 cmd = new ReserveInventoryCommandV1(order.getId(), List.of(items));
                        EventEnvelope<ReserveInventoryCommandV1> envelope = EventEnvelope.create("ReserveInventory", sagaId.toString(), "1.0", cmd);
                        emitCommand(sagaId, "ReserveInventory", envelope);
                    } else if (reply.replyType().equals("PaymentFailed")) {
                        saga.setStatus(SagaStatus.FAILED);
                        order.setStatus(OrderStatus.CANCELLED);
                    }
                    break;

                case RESERVE_INVENTORY:
                    if (reply.replyType().equals("InventoryReserved")) {
                        saga.setCurrentStep(SagaStep.SHIP_ORDER);
                        
                        ShipOrderCommandV1 cmd = new ShipOrderCommandV1(order.getId(), order.getShippingAddress());
                        EventEnvelope<ShipOrderCommandV1> envelope = EventEnvelope.create("ShipOrder", sagaId.toString(), "1.0", cmd);
                        emitCommand(sagaId, "ShipOrder", envelope);
                    } else if (reply.replyType().equals("InventoryFailed")) {
                        saga.setStatus(SagaStatus.COMPENSATING);
                        saga.setCurrentStep(SagaStep.COMPENSATE_PAYMENT);
                        
                        RefundPaymentCommandV1 cmd = new RefundPaymentCommandV1(order.getId(), order.getCustomerId(), order.getTotalAmount(), "InventoryFailed");
                        EventEnvelope<RefundPaymentCommandV1> envelope = EventEnvelope.create("RefundPayment", sagaId.toString(), "1.0", cmd);
                        emitCommand(sagaId, "RefundPayment", envelope);
                    }
                    break;

                case SHIP_ORDER:
                    if (reply.replyType().equals("ShipmentCreated")) {
                        saga.setStatus(SagaStatus.COMPLETED);
                        saga.setCurrentStep(SagaStep.END);
                        order.setStatus(OrderStatus.SHIPPED);
                    } else if (reply.replyType().equals("ShipmentFailed")) {
                        saga.setStatus(SagaStatus.COMPENSATING);
                        saga.setCurrentStep(SagaStep.COMPENSATE_INVENTORY);
                        
                        ReleaseInventoryCommandV1 cmd = new ReleaseInventoryCommandV1(order.getId());
                        EventEnvelope<ReleaseInventoryCommandV1> envelope = EventEnvelope.create("ReleaseInventory", sagaId.toString(), "1.0", cmd);
                        emitCommand(sagaId, "ReleaseInventory", envelope);
                    }
                    break;

                case COMPENSATE_INVENTORY:
                    if (reply.replyType().equals("InventoryReleased") || reply.replyType().equals("InventoryFailed")) {
                        saga.setCurrentStep(SagaStep.COMPENSATE_PAYMENT);
                        
                        RefundPaymentCommandV1 cmd = new RefundPaymentCommandV1(order.getId(), order.getCustomerId(), order.getTotalAmount(), "ShipmentFailed");
                        EventEnvelope<RefundPaymentCommandV1> envelope = EventEnvelope.create("RefundPayment", sagaId.toString(), "1.0", cmd);
                        emitCommand(sagaId, "RefundPayment", envelope);
                    }
                    break;

                case COMPENSATE_PAYMENT:
                    if (reply.replyType().equals("PaymentRefunded") || reply.replyType().equals("PaymentFailed")) {
                        saga.setStatus(SagaStatus.COMPENSATED);
                        saga.setCurrentStep(SagaStep.END);
                        order.setStatus(OrderStatus.CANCELLED);
                    }
                    break;
                    
                default:
                    log.warn("Unknown step {} for saga {}", saga.getCurrentStep(), sagaId);
            }
        } catch (Exception e) {
            log.error("Failed to process saga reply", e);
            throw new RuntimeException(e);
        }

        saga.setUpdatedAt(Instant.now());
        sagaInstanceRepository.save(saga);
        orderRepository.save(order);
    }

    private void emitCommand(UUID sagaId, String commandType, EventEnvelope<?> envelope) {
        String topic = getCommandTopic(commandType);
        try {
            String payload = objectMapper.writeValueAsString(envelope);
            OutboxEvent outboxEvent = new OutboxEvent();
            outboxEvent.setAggregateType("Saga");
            outboxEvent.setAggregateId(sagaId.toString());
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
            case "ProcessPayment", "RefundPayment" -> "payment.commands.v1";
            case "ReserveInventory", "ReleaseInventory" -> "inventory.commands.v1";
            case "ShipOrder" -> "shipping.commands.v1";
            default -> throw new IllegalArgumentException("Unknown command type: " + commandType);
        };
    }

    private void logSagaAction(UUID sagaId, String eventType, Object payloadObj) {
        try {
            String payload = objectMapper.writeValueAsString(payloadObj);
            SagaLog logEntry = SagaLog.builder()
                    .id(UUID.randomUUID())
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
