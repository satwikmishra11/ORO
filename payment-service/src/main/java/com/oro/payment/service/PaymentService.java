package com.oro.payment.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.payment.PaymentCompletedV1;
import com.oro.common.event.payment.PaymentFailedV1;
import com.oro.common.event.payment.PaymentRefundedV1;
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
    public void processOrderCreated(UUID eventId, UUID orderId, UUID customerId, BigDecimal totalAmount) {
        if (!idempotencyGuard.tryClaim("payment-service", eventId)) {
            log.info("Duplicate event {}, skipping payment processing for order {}", eventId, orderId);
            return;
        }

        log.info("Processing payment for order {} (amount: {})", orderId, totalAmount);
        
        Optional<CustomerBalance> balanceOpt = customerBalanceRepository.findByCustomerId(customerId.toString());
        
        if (balanceOpt.isPresent() && balanceOpt.get().getBalance().compareTo(totalAmount) >= 0) {
            CustomerBalance balance = balanceOpt.get();
            balance.setBalance(balance.getBalance().subtract(totalAmount));
            customerBalanceRepository.save(balance);

            Payment payment = Payment.builder()
                    .orderId(orderId.toString())
                    .customerId(customerId.toString())
                    .amount(totalAmount)
                    .status(PaymentStatus.COMPLETED)
                    .build();
            paymentRepository.save(payment);

            PaymentCompletedV1 payload = new PaymentCompletedV1(orderId, payment.getId());
            EventEnvelope<PaymentCompletedV1> envelope = EventEnvelope.create(
                    "PaymentCompletedV1",
                    orderId.toString(),
                    "1.0",
                    payload
            );

            saveOutboxEvent(orderId.toString(), "PaymentCompletedV1", envelope);
            log.info("Payment completed for order {}", orderId);
        } else {
            Payment payment = Payment.builder()
                    .orderId(orderId.toString())
                    .customerId(customerId.toString())
                    .amount(totalAmount)
                    .status(PaymentStatus.FAILED)
                    .build();
            paymentRepository.save(payment);

            String reason = balanceOpt.isEmpty() ? "Customer not found" : "Insufficient funds";
            PaymentFailedV1 payload = new PaymentFailedV1(orderId, reason);
            EventEnvelope<PaymentFailedV1> envelope = EventEnvelope.create(
                    "PaymentFailed",
                    orderId.toString(),
                    "1.0",
                    payload
            );

            saveOutboxEvent(orderId.toString(), "PaymentFailedV1", envelope);
            log.info("Payment failed for order {}: {}", orderId, reason);
        }
    }

    @Transactional
    public boolean processOrderCreatedOrchestration(UUID eventId, UUID orderId, UUID customerId, BigDecimal totalAmount) {
        if (!idempotencyGuard.tryClaim("payment-service-orchestration", eventId)) {
            log.info("Duplicate command {}, skipping payment processing for order {}", eventId, orderId);
            // If duplicate, we assume it was processed successfully. 
            // Better to check DB for actual status.
            return paymentRepository.findByOrderId(orderId.toString())
                    .map(p -> p.getStatus() == PaymentStatus.COMPLETED)
                    .orElse(false);
        }

        log.info("Orchestration: Processing payment for order {} (amount: {})", orderId, totalAmount);
        
        Optional<CustomerBalance> balanceOpt = customerBalanceRepository.findByCustomerId(customerId.toString());
        
        if (balanceOpt.isPresent() && balanceOpt.get().getBalance().compareTo(totalAmount) >= 0) {
            CustomerBalance balance = balanceOpt.get();
            balance.setBalance(balance.getBalance().subtract(totalAmount));
            customerBalanceRepository.save(balance);

            Payment payment = Payment.builder()
                    .orderId(orderId.toString())
                    .customerId(customerId.toString())
                    .amount(totalAmount)
                    .status(PaymentStatus.COMPLETED)
                    .build();
            paymentRepository.save(payment);
            
            return true;
        } else {
            Payment payment = Payment.builder()
                    .orderId(orderId.toString())
                    .customerId(customerId.toString())
                    .amount(totalAmount)
                    .status(PaymentStatus.FAILED)
                    .build();
            paymentRepository.save(payment);
            
            return false;
        }
    }

    @Transactional
    public void refundPayment(UUID orderId) {
        log.info("Processing refund for order: {}", orderId);
        
        Payment payment = paymentRepository.findByOrderId(orderId.toString()).orElse(null);
        if (payment == null || payment.getStatus() != PaymentStatus.COMPLETED) {
            log.warn("No completed payment found for order {}. Skipping refund.", orderId);
            return;
        }

        try {
            CustomerBalance balance = customerBalanceRepository.findByCustomerId(payment.getCustomerId())
                    .orElseThrow(() -> new RuntimeException("Customer balance not found for refund"));
            
            balance.setBalance(balance.getBalance().add(payment.getAmount()));
            customerBalanceRepository.save(balance);

            payment.setStatus(PaymentStatus.REFUNDED);
            paymentRepository.save(payment);

            PaymentRefundedV1 payload = new PaymentRefundedV1(orderId, payment.getId());
            EventEnvelope<PaymentRefundedV1> envelope = EventEnvelope.create(
                    "PaymentRefundedV1",
                    orderId.toString(),
                    "1.0",
                    payload
            );

            saveOutboxEvent(orderId.toString(), "PaymentRefundedV1", envelope);
            log.info("Successfully refunded payment for order {}", orderId);
        } catch (Exception e) {
            log.error("Error processing refund for order {}", orderId, e);
            throw e;
        }
    }

    @Transactional
    public void refundPaymentOrchestration(UUID eventId, UUID orderId) {
        if (!idempotencyGuard.tryClaim("payment-service-orchestration-refund", eventId)) {
            log.info("Duplicate refund command {}, skipping for order {}", eventId, orderId);
            return;
        }
        
        log.info("Orchestration: Processing refund for order: {}", orderId);
        
        Payment payment = paymentRepository.findByOrderId(orderId.toString()).orElse(null);
        if (payment == null || payment.getStatus() != PaymentStatus.COMPLETED) {
            log.warn("No completed payment found for order {}. Skipping refund.", orderId);
            return;
        }

        CustomerBalance balance = customerBalanceRepository.findByCustomerId(payment.getCustomerId())
                .orElseThrow(() -> new RuntimeException("Customer balance not found for refund"));
        
        balance.setBalance(balance.getBalance().add(payment.getAmount()));
        customerBalanceRepository.save(balance);

        payment.setStatus(PaymentStatus.REFUNDED);
        paymentRepository.save(payment);
    }

    private void saveOutboxEvent(String aggregateId, String eventType, Object envelope) {
        try {
            OutboxEvent outboxEvent = new OutboxEvent();
            outboxEvent.setAggregateType("Order"); // Payment acts on Order aggregate
            outboxEvent.setAggregateId(aggregateId);
            outboxEvent.setEventType(eventType);
            outboxEvent.setPayload(objectMapper.writeValueAsString(envelope));
            outboxEvent.setStatus(OutboxStatus.PENDING);
            outboxEventRepository.save(outboxEvent);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize outbox event payload", e);
        }
    }
}
