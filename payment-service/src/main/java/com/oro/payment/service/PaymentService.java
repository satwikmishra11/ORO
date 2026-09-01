package com.oro.payment.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.payment.PaymentCompletedV1;
import com.oro.common.event.payment.PaymentFailedV1;
import com.oro.idempotency.IdempotencyGuard;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.domain.OutboxStatus;
import com.oro.outbox.repository.OutboxEventRepository;
import com.oro.payment.domain.CustomerBalance;
import com.oro.payment.domain.Payment;
import com.oro.payment.domain.PaymentStatus;
import com.oro.payment.repository.CustomerBalanceRepository;
import com.oro.payment.repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentService {

    private final IdempotencyGuard idempotencyGuard;
    private final CustomerBalanceRepository customerBalanceRepository;
    private final PaymentRepository paymentRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public void processOrderCreated(UUID eventId, String orderId, String customerId, BigDecimal totalAmount) {
        if (!idempotencyGuard.tryClaim("payment-service", eventId)) {
            log.info("Duplicate event {}, skipping payment processing for order {}", eventId, orderId);
            return;
        }

        log.info("Processing payment for order {} (amount: {})", orderId, totalAmount);
        
        Optional<CustomerBalance> balanceOpt = customerBalanceRepository.findByCustomerId(customerId);
        
        if (balanceOpt.isPresent() && balanceOpt.get().getBalance().compareTo(totalAmount) >= 0) {
            CustomerBalance balance = balanceOpt.get();
            balance.setBalance(balance.getBalance().subtract(totalAmount));
            customerBalanceRepository.save(balance);

            Payment payment = Payment.builder()
                    .orderId(orderId)
                    .amount(totalAmount)
                    .status(PaymentStatus.COMPLETED)
                    .build();
            paymentRepository.save(payment);

            PaymentCompletedV1 payload = new PaymentCompletedV1(orderId, payment.getId(), totalAmount);
            EventEnvelope<PaymentCompletedV1> envelope = new EventEnvelope<>(
                    UUID.randomUUID(),
                    "PaymentCompletedV1",
                    orderId,
                    "1.0",
                    payload
            );

            saveOutboxEvent(orderId, "PaymentCompletedV1", envelope);
            log.info("Payment completed for order {}", orderId);
        } else {
            Payment payment = Payment.builder()
                    .orderId(orderId)
                    .amount(totalAmount)
                    .status(PaymentStatus.FAILED)
                    .build();
            paymentRepository.save(payment);

            String reason = balanceOpt.isEmpty() ? "Customer not found" : "Insufficient funds";
            PaymentFailedV1 payload = new PaymentFailedV1(orderId, reason);
            EventEnvelope<PaymentFailedV1> envelope = new EventEnvelope<>(
                    UUID.randomUUID(),
                    "PaymentFailedV1",
                    orderId,
                    "1.0",
                    payload
            );

            saveOutboxEvent(orderId, "PaymentFailedV1", envelope);
            log.info("Payment failed for order {}: {}", orderId, reason);
        }
    }

    private void saveOutboxEvent(String aggregateId, String eventType, Object payload) {
        try {
            OutboxEvent outboxEvent = new OutboxEvent();
            outboxEvent.setAggregateType("Order"); // Payment acts on Order aggregate
            outboxEvent.setAggregateId(aggregateId);
            outboxEvent.setEventType(eventType);
            outboxEvent.setPayload(objectMapper.writeValueAsString(payload));
            outboxEvent.setStatus(OutboxStatus.PENDING);
            outboxEventRepository.save(outboxEvent);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize outbox event payload", e);
        }
    }
}
