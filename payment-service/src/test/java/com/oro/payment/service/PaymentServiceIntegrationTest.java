package com.oro.payment.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.order.OrderCreatedV1;
import com.oro.common.event.payment.PaymentCompletedV1;
import com.oro.common.event.payment.PaymentFailedV1;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.repository.OutboxEventRepository;
import com.oro.payment.domain.CustomerBalance;
import com.oro.payment.domain.Payment;
import com.oro.payment.domain.PaymentStatus;
import com.oro.payment.repository.CustomerBalanceRepository;
import com.oro.payment.repository.PaymentRepository;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@Testcontainers
class PaymentServiceIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("outbox.topic", () -> "payments.events.v1");
        // Ensure auto-offset reset is earliest so consumer reads what we publish in test
        registry.add("spring.kafka.consumer.auto-offset-reset", () -> "earliest");
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private CustomerBalanceRepository customerBalanceRepository;

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("CREATE TABLE IF NOT EXISTS processed_events (" +
                "event_id UUID NOT NULL," +
                "consumer_name VARCHAR(255) NOT NULL," +
                "processed_at TIMESTAMP NOT NULL," +
                "PRIMARY KEY (event_id, consumer_name))");
                
        paymentRepository.deleteAll();
        customerBalanceRepository.deleteAll();
        outboxEventRepository.deleteAll();
        jdbcTemplate.execute("DELETE FROM processed_events");
    }

    @Test
    void shouldProcessPaymentSuccessfully() throws Exception {
        // Arrange
        UUID balanceId = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        BigDecimal amount = new BigDecimal("100.00");

        customerBalanceRepository.save(CustomerBalance.builder()
                .id(balanceId)
                .customerId(customerId.toString())
                .balance(new BigDecimal("500.00"))
                .build());

        UUID eventId = UUID.randomUUID();
        OrderCreatedV1 payload = new OrderCreatedV1(orderId, customerId, Collections.emptyList(), amount, "123 Test Ave");
        EventEnvelope<OrderCreatedV1> envelope = EventEnvelope.create("OrderCreatedV1", orderId.toString(), "1.0", payload);
        
        // Act
        kafkaTemplate.send("orders.events.v1", orderId.toString(), objectMapper.writeValueAsString(envelope)).join();

        // Assert
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            List<Payment> payments = paymentRepository.findAll();
            assertThat(payments).hasSize(1);
            assertThat(payments.get(0).getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        });

        CustomerBalance updatedBalance = customerBalanceRepository.findById(balanceId).orElseThrow();
        assertThat(updatedBalance.getBalance()).isEqualByComparingTo(new BigDecimal("400.00"));

        List<OutboxEvent> outboxEvents = outboxEventRepository.findAll();
        assertThat(outboxEvents).hasSize(1);
        assertThat(outboxEvents.get(0).getEventType()).isEqualTo("PaymentCompletedV1");
    }

    @Test
    void shouldFailPaymentWhenInsufficientFunds() throws Exception {
        // Arrange
        UUID balanceId = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        BigDecimal amount = new BigDecimal("1000.00"); // More than balance

        customerBalanceRepository.save(CustomerBalance.builder()
                .id(balanceId)
                .customerId(customerId.toString())
                .balance(new BigDecimal("100.00"))
                .build());

        UUID eventId = UUID.randomUUID();
        OrderCreatedV1 payload = new OrderCreatedV1(orderId, customerId, Collections.emptyList(), amount, "123 Test Ave");
        EventEnvelope<OrderCreatedV1> envelope = EventEnvelope.create("OrderCreatedV1", orderId.toString(), "1.0", payload);
        
        // Act
        kafkaTemplate.send("orders.events.v1", orderId.toString(), objectMapper.writeValueAsString(envelope)).join();

        // Assert
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            List<Payment> payments = paymentRepository.findAll();
            assertThat(payments).hasSize(1);
            assertThat(payments.get(0).getStatus()).isEqualTo(PaymentStatus.FAILED);
        });

        CustomerBalance updatedBalance = customerBalanceRepository.findById(balanceId).orElseThrow();
        assertThat(updatedBalance.getBalance()).isEqualByComparingTo(new BigDecimal("100.00")); // Unchanged

        List<OutboxEvent> outboxEvents = outboxEventRepository.findAll();
        assertThat(outboxEvents).hasSize(1);
        assertThat(outboxEvents.get(0).getEventType()).isEqualTo("PaymentFailedV1");
    }

    @Test
    void shouldProcessEventIdempotently() throws Exception {
        // Arrange
        UUID balanceId = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        BigDecimal amount = new BigDecimal("50.00");

        customerBalanceRepository.save(CustomerBalance.builder()
                .id(balanceId)
                .customerId(customerId.toString())
                .balance(new BigDecimal("200.00"))
                .build());

        UUID eventId = UUID.randomUUID();
        OrderCreatedV1 payload = new OrderCreatedV1(orderId, customerId, Collections.emptyList(), amount, "123 Test Ave");
        EventEnvelope<OrderCreatedV1> envelope = EventEnvelope.create("OrderCreatedV1", orderId.toString(), "1.0", payload);
        String message = objectMapper.writeValueAsString(envelope);
        
        // Act - Send the EXACT same event ID twice
        kafkaTemplate.send("orders.events.v1", orderId.toString(), message).join();
        kafkaTemplate.send("orders.events.v1", orderId.toString(), message).join();

        // Assert
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            List<Payment> payments = paymentRepository.findAll();
            assertThat(payments).isNotEmpty();
        });

        // Wait a bit to ensure the second message is processed and ignored
        Thread.sleep(2000);

        List<Payment> payments = paymentRepository.findAll();
        assertThat(payments).hasSize(1); // Only 1 payment created!
        
        CustomerBalance updatedBalance = customerBalanceRepository.findById(balanceId).orElseThrow();
        assertThat(updatedBalance.getBalance()).isEqualByComparingTo(new BigDecimal("150.00")); // Deducted only once
    }
}
