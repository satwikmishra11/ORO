package com.oro.payment.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.idempotency.IdempotencyGuard;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.repository.OutboxEventRepository;
import com.oro.payment.domain.CustomerBalance;
import com.oro.payment.domain.Payment;
import com.oro.payment.domain.PaymentStatus;
import com.oro.payment.repository.CustomerBalanceRepository;
import com.oro.payment.repository.PaymentRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class PaymentServiceTest {

    @Mock
    private IdempotencyGuard idempotencyGuard;

    @Mock
    private CustomerBalanceRepository customerBalanceRepository;

    @Mock
    private PaymentRepository paymentRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private ObjectMapper objectMapper;

    @InjectMocks
    private PaymentService paymentService;

    @Test
    void shouldDeductBalanceWhenFundsAreSufficient() throws Exception {
        // Arrange
        UUID eventId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();
        BigDecimal amount = BigDecimal.valueOf(100.0);

        when(idempotencyGuard.tryClaim("payment-service", eventId)).thenReturn(true);
        
        CustomerBalance balance = new CustomerBalance();
        balance.setCustomerId(customerId.toString());
        balance.setBalance(BigDecimal.valueOf(500.0));
        when(customerBalanceRepository.findByCustomerId(customerId.toString())).thenReturn(Optional.of(balance));

        when(objectMapper.writeValueAsString(any())).thenReturn("{\"dummy\":\"json\"}");

        // Act
        paymentService.processOrderCreated(eventId, orderId, customerId, amount);

        // Assert
        assertThat(balance.getBalance()).isEqualByComparingTo(BigDecimal.valueOf(400.0));
        verify(customerBalanceRepository).save(balance);

        ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
        verify(paymentRepository).save(paymentCaptor.capture());
        assertThat(paymentCaptor.getValue().getStatus()).isEqualTo(PaymentStatus.COMPLETED);

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("PaymentCompletedV1");
    }

    @Test
    void shouldFailPaymentWhenFundsAreInsufficient() throws Exception {
        // Arrange
        UUID eventId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();
        BigDecimal amount = BigDecimal.valueOf(1000.0);

        when(idempotencyGuard.tryClaim("payment-service", eventId)).thenReturn(true);
        
        CustomerBalance balance = new CustomerBalance();
        balance.setCustomerId(customerId.toString());
        balance.setBalance(BigDecimal.valueOf(500.0)); // Insufficient
        when(customerBalanceRepository.findByCustomerId(customerId.toString())).thenReturn(Optional.of(balance));

        when(objectMapper.writeValueAsString(any())).thenReturn("{\"dummy\":\"json\"}");

        // Act
        paymentService.processOrderCreated(eventId, orderId, customerId, amount);

        // Assert
        verify(customerBalanceRepository, never()).save(balance);

        ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
        verify(paymentRepository).save(paymentCaptor.capture());
        assertThat(paymentCaptor.getValue().getStatus()).isEqualTo(PaymentStatus.FAILED);

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("PaymentFailedV1");
    }
}
