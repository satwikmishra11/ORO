package com.oro.order.service;

import com.oro.order.api.dto.CreateOrderItemRequest;
import com.oro.order.api.dto.CreateOrderRequest;
import com.oro.order.api.dto.OrderResponse;
import com.oro.order.domain.OrderStatus;
import com.oro.order.repository.OrderRepository;
import com.oro.outbox.repository.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.testcontainers.containers.GenericContainer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;

@SpringBootTest
@Testcontainers
class OrderServiceIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getFirstMappedPort());
        registry.add("spring.autoconfigure.exclude", () -> "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration");
    }

    @Autowired
    private OrderService orderService;

    @MockBean
    private org.springframework.kafka.core.KafkaTemplate<String, String> kafkaTemplate;



    @Autowired
    private OrderRepository orderRepository;

    @SpyBean
    private OutboxEventRepository outboxEventRepository;

    @BeforeEach
    void setup() {
        orderRepository.deleteAll();
        outboxEventRepository.deleteAll();
    }

    @Test
    void shouldCreateOrderAndOutboxEventAtomically() {
        // Given
        CreateOrderRequest request = CreateOrderRequest.builder()
                .customerId(UUID.randomUUID()).shippingAddress("123 Main St")
                .items(List.of(
                        CreateOrderItemRequest.builder()
                                .productId(UUID.randomUUID())
                                .quantity(2)
                                .unitPrice(BigDecimal.valueOf(100.50))
                                .build()
                ))
                .build();

        // When
        OrderResponse response = orderService.createOrder(request);

        // Then
        assertThat(response).isNotNull();
        assertThat(response.getId()).isNotNull();
        assertThat(response.getStatus()).isEqualTo(OrderStatus.CREATED);

        // Verify DB state
        assertThat(orderRepository.count()).isEqualTo(1);
        assertThat(outboxEventRepository.count()).isEqualTo(1);

        var outboxEvent = outboxEventRepository.findAll().get(0);
        assertThat(outboxEvent.getAggregateType()).isEqualTo("Order");
        assertThat(outboxEvent.getPayload()).contains(response.getId().toString());
    }

    @Test
    void shouldRollbackBothWhenOutboxSaveFails() {
        // Given
        Mockito.doThrow(new RuntimeException("Simulated DB failure for Outbox"))
                .when(outboxEventRepository).save(any());

        CreateOrderRequest request = CreateOrderRequest.builder()
                .customerId(UUID.randomUUID()).shippingAddress("123 Main St")
                .items(List.of(
                        CreateOrderItemRequest.builder()
                                .productId(UUID.randomUUID())
                                .quantity(1)
                                .unitPrice(BigDecimal.valueOf(50.0))
                                .build()
                ))
                .build();

        // When & Then
        RuntimeException exception = assertThrows(RuntimeException.class, () -> {
            orderService.createOrder(request);
        });

        assertThat(exception.getMessage()).isEqualTo("Simulated DB failure for Outbox");

        // Verify Atomicity: Neither Order nor Outbox should exist
        assertThat(orderRepository.count()).isZero();
        assertThat(outboxEventRepository.count()).isZero();
    }
}
