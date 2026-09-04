package com.oro.order.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.order.api.dto.CreateOrderItemRequest;
import com.oro.order.api.dto.CreateOrderRequest;
import com.oro.order.repository.OrderRepository;
import com.oro.outbox.repository.OutboxEventRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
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
import org.testcontainers.containers.GenericContainer;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@Testcontainers
class OutboxRelayIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getFirstMappedPort());
    }

    @Autowired
    private OrderService orderService;



    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ObjectMapper objectMapper;

    private KafkaConsumer<String, String> consumer;
    private ExecutorService consumerExecutor;
    private final List<ConsumerRecord<String, String>> receivedRecords = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setup() {
        orderRepository.deleteAll();
        outboxEventRepository.deleteAll();
        receivedRecords.clear();

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList("orders.events.v1"));

        consumerExecutor = Executors.newSingleThreadExecutor();
        consumerExecutor.submit(() -> {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                    for (ConsumerRecord<String, String> record : records) {
                        receivedRecords.add(record);
                    }
                }
            } catch (org.apache.kafka.common.errors.WakeupException e) {
                // Ignore exception if closing
            } finally {
                consumer.close();
            }
        });
    }

    @AfterEach
    void teardown() {
        if (consumer != null) {
            consumer.wakeup();
        }
        if (consumerExecutor != null) {
            consumerExecutor.shutdown();
        }
    }

    @Test
    void shouldRelayOutboxEventToKafka() {
        // Given an order is created
        CreateOrderRequest request = CreateOrderRequest.builder()
                .customerId(UUID.randomUUID()).shippingAddress("123 Main St")
                .items(List.of(
                        CreateOrderItemRequest.builder()
                                .productId(UUID.randomUUID())
                                .quantity(1)
                                .unitPrice(BigDecimal.TEN)
                                .build()
                ))
                .build();

        var response = orderService.createOrder(request);

        // Then wait for the outbox relay to pick it up and publish to Kafka
        await().atMost(Duration.ofSeconds(15)).until(() -> !receivedRecords.isEmpty());

        // Assert message payload
        ConsumerRecord<String, String> record = receivedRecords.get(0);
        assertThat(record.key()).isEqualTo(response.getId().toString());

        try {
            EventEnvelope<?> envelope = objectMapper.readValue(record.value(), EventEnvelope.class);
            assertThat(envelope.eventType()).isEqualTo("OrderCreated");
            assertThat(envelope.aggregateId()).isEqualTo(response.getId().toString());
            assertThat(envelope.version()).isEqualTo("v1");
            assertThat(envelope.payload()).isNotNull();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
