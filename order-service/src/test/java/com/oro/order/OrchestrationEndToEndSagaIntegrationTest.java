package com.oro.order;

import com.oro.inventory.InventoryApplication;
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
public class OrchestrationEndToEndSagaIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withCopyFileToContainer(MountableFile.forHostPath("../postgres-init.sql"), "/docker-entrypoint-initdb.d/init.sql");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0"));

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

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
        registry.add("saga.mode", () -> "ORCHESTRATION");
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getFirstMappedPort());
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private OrderRepository orderRepository;

    @BeforeAll
    static void startOtherServices() {
        // Start Payment Service
        paymentCtx = new SpringApplicationBuilder(PaymentApplication.class)
                .properties(
                        "spring.config.name=payment-test",
                        "server.port=0",
                        "spring.datasource.url=" + postgres.getJdbcUrl() + "&currentSchema=payment_db",
                        "spring.datasource.username=" + postgres.getUsername(),
                        "spring.datasource.password=" + postgres.getPassword(),
                        "spring.datasource.driver-class-name=org.postgresql.Driver",
                        "spring.jpa.database-platform=org.hibernate.dialect.PostgreSQLDialect",
                        "spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                        "spring.kafka.consumer.group-id=payment-service-group",
                        "spring.kafka.consumer.auto-offset-reset=earliest",
                        "outbox.topic=payments.events.v1",
                        "spring.jpa.hibernate.ddl-auto=update"
                ).run();

        // Start Inventory Service
        inventoryCtx = new SpringApplicationBuilder(InventoryApplication.class)
                .properties(
                        "spring.config.name=inventory-test",
                        "server.port=0",
                        "spring.datasource.url=" + postgres.getJdbcUrl() + "&currentSchema=inventory_db",
                        "spring.datasource.username=" + postgres.getUsername(),
                        "spring.datasource.password=" + postgres.getPassword(),
                        "spring.datasource.driver-class-name=org.postgresql.Driver",
                        "spring.jpa.database-platform=org.hibernate.dialect.PostgreSQLDialect",
                        "spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                        "spring.kafka.consumer.group-id=inventory-service-group",
                        "spring.kafka.consumer.auto-offset-reset=earliest",
                        "outbox.topic=inventory.events.v1",
                        "spring.jpa.hibernate.ddl-auto=update"
                ).run();

        // Start Shipping Service
        shippingCtx = new SpringApplicationBuilder(ShippingApplication.class)
                .properties(
                        "spring.config.name=shipping-test",
                        "server.port=0",
                        "spring.datasource.url=" + postgres.getJdbcUrl() + "&currentSchema=shipping_db",
                        "spring.datasource.username=" + postgres.getUsername(),
                        "spring.datasource.password=" + postgres.getPassword(),
                        "spring.datasource.driver-class-name=org.postgresql.Driver",
                        "spring.jpa.database-platform=org.hibernate.dialect.PostgreSQLDialect",
                        "spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                        "spring.kafka.consumer.group-id=shipping-service-group",
                        "spring.kafka.consumer.auto-offset-reset=earliest",
                        "outbox.topic=shipping.events.v1",
                        "spring.jpa.hibernate.ddl-auto=update"
                ).run();
    }

    @AfterAll
    static void stopOtherServices() {
        if (paymentCtx != null) paymentCtx.close();
        if (inventoryCtx != null) inventoryCtx.close();
        if (shippingCtx != null) shippingCtx.close();
    }

    @Test
    void shouldCompleteSagaAndShipOrder() {
        // We know CUST-100 has 5000 balance and product 11111111-1111-1111-1111-111111111111 has 100 stock
        // POST /orders
        Map<String, Object> request = Map.of(
                "customerId", "22222222-2222-2222-2222-222222222222",
                "shippingAddress", "123 Main St",
                "items", List.of(
                        Map.of(
                                "productId", "11111111-1111-1111-1111-111111111111",
                                "quantity", 2,
                                "unitPrice", 100.0
                        )
                )
        );

        ResponseEntity<Map> response = restTemplate.postForEntity("/orders", request, Map.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        
        String orderIdStr = (String) response.getBody().get("id");
        UUID orderId = UUID.fromString(orderIdStr);

        // Await order status to become SHIPPED
        await().atMost(30, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).untilAsserted(() -> {
            var order = orderRepository.findById(orderId).orElseThrow();
            assertThat(order.getStatus()).isEqualTo(OrderStatus.SHIPPED);
        });
    }

    @Test
    void shouldCancelOrderOnPaymentFailure() {
        // Amount > 5000 will fail payment
        Map<String, Object> request = Map.of(
                "customerId", "22222222-2222-2222-2222-222222222222",
                "shippingAddress", "123 Main St",
                "items", List.of(
                        Map.of(
                                "productId", "11111111-1111-1111-1111-111111111111",
                                "quantity", 1,
                                "unitPrice", 6000.0
                        )
                )
        );

        ResponseEntity<Map> response = restTemplate.postForEntity("/orders", request, Map.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        
        UUID orderId = UUID.fromString((String) response.getBody().get("id"));

        await().atMost(30, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).untilAsserted(() -> {
            var order = orderRepository.findById(orderId).orElseThrow();
            assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        });
    }

    @Test
    void shouldRefundPaymentOnInventoryFailure() throws Exception {
        // Product 33333333-3333-3333-3333-333333333333 has 10 stock. Order 15 -> fail.
        Map<String, Object> request = Map.of(
                "customerId", "22222222-2222-2222-2222-222222222222",
                "shippingAddress", "123 Main St",
                "items", List.of(
                        Map.of(
                                "productId", "33333333-3333-3333-3333-333333333333",
                                "quantity", 15,
                                "unitPrice", 10.0
                        )
                )
        );

        ResponseEntity<Map> response = restTemplate.postForEntity("/orders", request, Map.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        
        UUID orderId = UUID.fromString((String) response.getBody().get("id"));

        // Wait for order to be cancelled
        await().atMost(30, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).untilAsserted(() -> {
            var order = orderRepository.findById(orderId).orElseThrow();
            assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        });

        // Verify payment is refunded in the database
        try (var conn = java.sql.DriverManager.getConnection(postgres.getJdbcUrl() + "&currentSchema=payment_db", postgres.getUsername(), postgres.getPassword())) {
            try (var stmt = conn.prepareStatement("SELECT status FROM payments WHERE order_id = ?")) {
                stmt.setString(1, orderId.toString());
                var rs = stmt.executeQuery();
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString("status")).isEqualTo("REFUNDED");
            }
        }
    }

    @Test
    void shouldReleaseInventoryAndRefundOnShippingFailure() throws Exception {
        // Shipping address "INVALID" -> fail shipment
        Map<String, Object> request = Map.of(
                "customerId", "22222222-2222-2222-2222-222222222222",
                "shippingAddress", "INVALID ADDRESS",
                "items", List.of(
                        Map.of(
                                "productId", "22222222-2222-2222-2222-222222222222",
                                "quantity", 2,
                                "unitPrice", 10.0
                        )
                )
        );

        ResponseEntity<Map> response = restTemplate.postForEntity("/orders", request, Map.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        
        UUID orderId = UUID.fromString((String) response.getBody().get("id"));

        // Wait for order to be cancelled
        await().atMost(30, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).untilAsserted(() -> {
            var order = orderRepository.findById(orderId).orElseThrow();
            assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        });

        // Verify payment is refunded
        try (var conn = java.sql.DriverManager.getConnection(postgres.getJdbcUrl() + "&currentSchema=payment_db", postgres.getUsername(), postgres.getPassword())) {
            try (var stmt = conn.prepareStatement("SELECT status FROM payments WHERE order_id = ?")) {
                stmt.setString(1, orderId.toString());
                var rs = stmt.executeQuery();
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString("status")).isEqualTo("REFUNDED");
            }
        }

        // Verify inventory is released
        // (Initial available was 50, reserved was 0. So it should be back to 50 and 0)
        try (var conn = java.sql.DriverManager.getConnection(postgres.getJdbcUrl() + "&currentSchema=inventory_db", postgres.getUsername(), postgres.getPassword())) {
            try (var stmt = conn.prepareStatement("SELECT available_qty, reserved_qty FROM product_stock WHERE product_id = ?")) {
                stmt.setObject(1, UUID.fromString("22222222-2222-2222-2222-222222222222"));
                var rs = stmt.executeQuery();
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt("available_qty")).isEqualTo(50);
                assertThat(rs.getInt("reserved_qty")).isEqualTo(0);
            }
        }
    }
}
