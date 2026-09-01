package com.oro.inventory.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.payment.PaymentCompletedV1;
import com.oro.inventory.domain.InventoryOrderLine;
import com.oro.inventory.domain.ProductStock;
import com.oro.inventory.repository.InventoryOrderLineRepository;
import com.oro.inventory.repository.ProductStockRepository;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.repository.OutboxEventRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
public class InventoryConcurrencyIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("testdb")
            .withUsername("testuser")
            .withPassword("testpass");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0"));

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "update");
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        // Disable the outbox relay so it doesn't poll and mess with our assertions
        registry.add("oro.outbox.polling.enabled", () -> "false");
    }

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private ProductStockRepository productStockRepository;
    
    @Autowired
    private InventoryOrderLineRepository inventoryOrderLineRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;
    
    @Autowired
    private ObjectMapper objectMapper;

    private UUID productId;

    @BeforeEach
    void setUp() {
        outboxEventRepository.deleteAll();
        inventoryOrderLineRepository.deleteAll();
        productStockRepository.deleteAll();
        
        productId = UUID.randomUUID();
        ProductStock stock = ProductStock.builder()
                .productId(productId)
                .availableQty(10)
                .reservedQty(0)
                .build();
        productStockRepository.save(stock);
    }
    
    @AfterEach
    void tearDown() {
        outboxEventRepository.deleteAll();
        inventoryOrderLineRepository.deleteAll();
        productStockRepository.deleteAll();
    }

    @Test
    void shouldHandleConcurrentReservationsSuccessfully() throws InterruptedException {
        // Setup two competing orders that want 8 items each. 
        // Only 10 are available, so one should succeed, one should fail.
        UUID orderId1 = UUID.randomUUID();
        UUID orderId2 = UUID.randomUUID();
        
        inventoryOrderLineRepository.save(InventoryOrderLine.builder()
                .orderId(orderId1).productId(productId).quantity(8).build());
        inventoryOrderLineRepository.save(InventoryOrderLine.builder()
                .orderId(orderId2).productId(productId).quantity(8).build());

        int threadCount = 2;
        ExecutorService executorService = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch endLatch = new CountDownLatch(threadCount);

        Runnable task1 = () -> {
            try {
                startLatch.await();
                inventoryService.processPaymentCompleted(orderId1);
            } catch (Exception e) {
                // Expected to throw InsufficientStockException if it fails
            } finally {
                endLatch.countDown();
            }
        };

        Runnable task2 = () -> {
            try {
                startLatch.await();
                inventoryService.processPaymentCompleted(orderId2);
            } catch (Exception e) {
                // Expected to throw
            } finally {
                endLatch.countDown();
            }
        };

        executorService.submit(task1);
        executorService.submit(task2);
        
        // Unleash both threads at exactly the same time
        startLatch.countDown();
        endLatch.await(5, TimeUnit.SECONDS);
        
        // Assertions
        ProductStock stock = productStockRepository.findByProductId(productId).orElseThrow();
        // Since one succeeded (deducts 8), available is 2, reserved is 8
        assertThat(stock.getAvailableQty()).isEqualTo(2);
        assertThat(stock.getReservedQty()).isEqualTo(8);
        
        List<OutboxEvent> outboxEvents = outboxEventRepository.findAll();
        assertThat(outboxEvents).hasSize(2); // One success, one failure
        
        long successCount = outboxEvents.stream()
                .filter(e -> "InventoryReserved".equals(e.getEventType()))
                .count();
        long failureCount = outboxEvents.stream()
                .filter(e -> "InventoryFailed".equals(e.getEventType()))
                .count();
                
        assertThat(successCount).isEqualTo(1);
        assertThat(failureCount).isEqualTo(1);
    }
}
