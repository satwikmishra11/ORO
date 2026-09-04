package com.oro.order;

import com.oro.inventory.InventoryApplication;
import com.oro.order.api.dto.OrderResponse;
import com.oro.order.cqrs.OrderView;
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
public class CqrsIntegrationTest {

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
        // CQRS works in choreography mode in this test
        registry.add("saga.mode", () -> "CHOREOGRAPHY");
    }

    @Autowired
    private TestRestTemplate restTemplate;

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
    void shouldMaintainEventualConsistencyInReadModel() {
        Map<String, Object> request = Map.of(
                "customerId", "22222222-2222-2222-2222-222222222222",
                "shippingAddress", "123 Main St",
                "items", List.of(Map.of("productId", "11111111-1111-1111-1111-111111111111", "quantity", 2, "unitPrice", 100.0))
        );

        ResponseEntity<Map> response = restTemplate.postForEntity("/orders", request, Map.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        String orderIdStr = (String) response.getBody().get("id");

        // Verify the CQRS endpoint
        await().atMost(30, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).untilAsserted(() -> {
            ResponseEntity<OrderView> cqrsResponse = restTemplate.getForEntity("/orders/" + orderIdStr + "/status", OrderView.class);
            assertThat(cqrsResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(cqrsResponse.getBody()).isNotNull();
            assertThat(cqrsResponse.getBody().getStatus()).isEqualTo("COMPLETED");
            assertThat(cqrsResponse.getBody().getTimeline()).hasSizeGreaterThanOrEqualTo(4);
        });
    }
}
