package com.oro.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.inventory.InventoryReservedV1;
import com.oro.common.event.payment.PaymentCompletedV1;
import com.oro.common.event.shipping.ShipmentCreatedV1;
import com.oro.inventory.InventoryApplication;
import com.oro.order.cqrs.OrderView;
import com.oro.order.domain.OrderStatus;
import com.oro.order.repository.OrderRepository;
import com.oro.payment.PaymentApplication;
import com.oro.shipping.ShippingApplication;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, classes = OrderApplication.class)
@Testcontainers
public class ChaosIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withCopyFileToContainer(MountableFile.forHostPath("../postgres-init.sql"), "/docker-entrypoint-initdb.d/init.sql");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0"));

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    static ConfigurableApplicationContext paymentCtx;
    static ConfigurableApplicationContext inventoryCtx;
    static ConfigurableApplicationContext shippingCtx;

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> postgres.getJdbcUrl() + "&currentSchema=order_db");
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
        registry.add("spring.jpa.database-platform", () -> "org.hibernate.dialect.PostgreSQLDialect");
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "update");
        registry.add("outbox.topic", () -> "orders.events.v1");
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", redis::getFirstMappedPort);
        registry.add("saga.mode", () -> "CHOREOGRAPHY"); // Ensure choreography for event driving
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @org.springframework.boot.test.mock.mockito.MockBean
    private org.springframework.data.redis.core.StringRedisTemplate stringRedisTemplate;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeAll
    static void startOtherServices() {
        paymentCtx = new SpringApplicationBuilder(PaymentApplication.class)
                .properties("spring.config.name=payment-test", "server.port=0",
                        "spring.datasource.url=" + postgres.getJdbcUrl() + "&currentSchema=payment_db",
                        "spring.datasource.username=" + postgres.getUsername(),
                        "spring.datasource.password=" + postgres.getPassword(),
                        "spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                        "spring.kafka.consumer.auto-offset-reset=earliest",
                        "spring.jpa.hibernate.ddl-auto=update",
                        "outbox.topic=payments.events.v1").run();

        inventoryCtx = new SpringApplicationBuilder(InventoryApplication.class)
                .properties("spring.config.name=inventory-test", "server.port=0",
                        "spring.datasource.url=" + postgres.getJdbcUrl() + "&currentSchema=inventory_db",
                        "spring.datasource.username=" + postgres.getUsername(),
                        "spring.datasource.password=" + postgres.getPassword(),
                        "spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                        "spring.kafka.consumer.auto-offset-reset=earliest",
                        "spring.jpa.hibernate.ddl-auto=update",
                        "outbox.topic=inventory.events.v1").run();

        shippingCtx = new SpringApplicationBuilder(ShippingApplication.class)
                .properties("spring.config.name=shipping-test", "server.port=0",
                        "spring.datasource.url=" + postgres.getJdbcUrl() + "&currentSchema=shipping_db",
                        "spring.datasource.username=" + postgres.getUsername(),
                        "spring.datasource.password=" + postgres.getPassword(),
                        "spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                        "spring.kafka.consumer.auto-offset-reset=earliest",
                        "spring.jpa.hibernate.ddl-auto=update",
                        "outbox.topic=shipping.events.v1").run();
    }

    @AfterAll
    static void stopOtherServices() {
        if (paymentCtx != null) paymentCtx.close();
        if (inventoryCtx != null) inventoryCtx.close();
        if (shippingCtx != null) shippingCtx.close();
    }

    @Test
    void shouldHandleDuplicateDeliveryIdempotently() throws Exception {
        Map<String, Object> request = Map.of(
                "customerId", "22222222-2222-2222-2222-222222222222",
                "shippingAddress", "123 Main St",
                "items", List.of(Map.of("productId", "11111111-1111-1111-1111-111111111111", "quantity", 2, "unitPrice", 100.0))
        );

        ResponseEntity<Map> response = restTemplate.postForEntity("/orders", request, Map.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        
        String orderIdStr = (String) response.getBody().get("id");
        UUID orderId = UUID.fromString(orderIdStr);

        // Await order status to become SHIPPED (or COMPLETED in read model)
        await().atMost(30, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).untilAsserted(() -> {
            var order = orderRepository.findById(orderId).orElseThrow();
            assertThat(order.getStatus()).isEqualTo(OrderStatus.SHIPPED);
        });

        // Now manually republish PaymentCompletedV1 with the SAME EVENT ID to simulate a redelivery.
        // Wait, where do we get the event ID? We don't have it easily. We can just create a new envelope but with a fixed old ID, 
        // OR better yet, just publish ANY EventEnvelope with an ID we know was processed.
        // Even simpler: publish a BRAND NEW event ID for PaymentCompleted but same order ID.
        // Wait, if it's a brand new event ID, the idempotency guard will ALLOW it, and it will try to deduct balance again!
        // We want to test the idempotency guard on EXACT duplicate event ID.
        // Since we don't know the event ID the system generated, let's just publish a known PaymentCompleted twice ourselves right now!
        
        UUID manualOrderId = UUID.randomUUID();
        UUID manualEventId = UUID.randomUUID();
        
        PaymentCompletedV1 payload = new PaymentCompletedV1(manualOrderId, UUID.randomUUID());
        EventEnvelope<PaymentCompletedV1> duplicateEvent = EventEnvelope.create("PaymentCompletedV1", manualOrderId.toString(), "1.0", payload);
        
        // Force the event ID to our known UUID
        // EventEnvelope is a record, let's serialize and modify JSON
        String json = objectMapper.writeValueAsString(duplicateEvent);
        json = json.replace(duplicateEvent.eventId().toString(), manualEventId.toString());

        // Publish first time
        kafkaTemplate.send("payments.events.v1", manualOrderId.toString(), json);
        
        // Publish second time immediately
        kafkaTemplate.send("payments.events.v1", manualOrderId.toString(), json);
        
        // Wait a bit to ensure consumers process it
        Thread.sleep(5000);
        
        // Assert idempotency guard has only ONE entry for this event ID for 'order-saga-PaymentCompleted'
        try (var conn = java.sql.DriverManager.getConnection(postgres.getJdbcUrl() + "&currentSchema=order_db", postgres.getUsername(), postgres.getPassword())) {
            try (var stmt = conn.prepareStatement("SELECT COUNT(*) as cnt FROM processed_events WHERE event_id = ? AND consumer_name = 'order-saga-PaymentCompletedV1'")) {
                stmt.setObject(1, manualEventId);
                var rs = stmt.executeQuery();
                assertThat(rs.next()).isTrue();
                // It should have only processed exactly once
                assertThat(rs.getInt("cnt")).isEqualTo(1);
            }
        }
    }

    @Test
    void shouldHandleOutOfOrderDeliveryGracefully() throws Exception {
        // We will create an order, but manually publish InventoryReserved first, then PaymentCompleted.
        Map<String, Object> request = Map.of(
                "customerId", "22222222-2222-2222-2222-222222222222",
                "shippingAddress", "123 Main St",
                "items", List.of(Map.of("productId", "11111111-1111-1111-1111-111111111111", "quantity", 2, "unitPrice", 100.0))
        );

        ResponseEntity<Map> response = restTemplate.postForEntity("/orders", request, Map.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        
        String orderIdStr = (String) response.getBody().get("id");
        UUID orderId = UUID.fromString(orderIdStr);

        // Before PaymentCompletes (or while it's processing), we inject an out-of-order ShipmentCreated
        // Actually, let's just publish a ShipmentCreated event manually immediately!
        ShipmentCreatedV1 payload = new ShipmentCreatedV1(orderId, orderId);
        EventEnvelope<ShipmentCreatedV1> envelope = EventEnvelope.create("ShipmentCreated", orderId.toString(), "1.0", payload);
        
        kafkaTemplate.send("shipping.events.v1", orderId.toString(), objectMapper.writeValueAsString(envelope));

        // The real saga will continue and eventually publish PaymentCompleted and InventoryReserved.
        // Because of our state guard, the state should ultimately end up at SHIPPED in DB and COMPLETED in CQRS,
        // and NOT regress back to INVENTORY_PENDING.
        
        await().atMost(30, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).untilAsserted(() -> {
            var order = orderRepository.findById(orderId).orElseThrow();
            assertThat(order.getStatus()).isEqualTo(OrderStatus.SHIPPED);
            
            ResponseEntity<OrderView> cqrsResponse = restTemplate.getForEntity("/orders/" + orderIdStr + "/status", OrderView.class);
            assertThat(cqrsResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(cqrsResponse.getBody().getStatus()).isEqualTo("COMPLETED");
        });
        
        // Let's wait another 5 seconds to ensure any late-arriving events from the real saga don't downgrade the status
        Thread.sleep(5000);
        
        var finalOrder = orderRepository.findById(orderId).orElseThrow();
        assertThat(finalOrder.getStatus()).isEqualTo(OrderStatus.SHIPPED); // It shouldn't be INVENTORY_PENDING
        
        ResponseEntity<OrderView> finalCqrs = restTemplate.getForEntity("/orders/" + orderIdStr + "/status", OrderView.class);
        assertThat(finalCqrs.getBody().getStatus()).isEqualTo("COMPLETED");
    }
}
