package com.oro.idempotency;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(classes = TestApplication.class)
@Testcontainers
class IdempotencyGuardIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("testdb")
            .withUsername("test")
            .withPassword("test");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.datasource.driver-class-name", postgres::getDriverClassName);
    }

    @Autowired
    private IdempotencyGuard idempotencyGuard;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeAll
    static void setupDatabase(@Autowired JdbcTemplate jdbcTemplate) {
        jdbcTemplate.execute("""
            CREATE TABLE IF NOT EXISTS processed_events (
                event_id UUID NOT NULL,
                consumer_name VARCHAR(255) NOT NULL,
                processed_at TIMESTAMP NOT NULL,
                PRIMARY KEY (event_id, consumer_name)
            )
        """);
    }

    @Test
    void shouldClaimEventSuccessfullyTheFirstTime() {
        UUID eventId = UUID.randomUUID();
        String consumer = "consumer-A";

        boolean claimed = idempotencyGuard.tryClaim(consumer, eventId);
        
        assertThat(claimed).isTrue();
    }

    @Test
    void shouldReturnFalseWhenClaimingSameEventTwiceForSameConsumer() {
        UUID eventId = UUID.randomUUID();
        String consumer = "consumer-B";

        // First attempt succeeds
        boolean firstClaim = idempotencyGuard.tryClaim(consumer, eventId);
        assertThat(firstClaim).isTrue();

        // Second attempt fails
        boolean secondClaim = idempotencyGuard.tryClaim(consumer, eventId);
        assertThat(secondClaim).isFalse();
    }

    @Test
    void shouldAllowDifferentConsumersToClaimTheSameEvent() {
        UUID eventId = UUID.randomUUID();
        String consumerOne = "consumer-C1";
        String consumerTwo = "consumer-C2";

        // Consumer 1 claims it
        boolean claim1 = idempotencyGuard.tryClaim(consumerOne, eventId);
        assertThat(claim1).isTrue();

        // Consumer 2 claims the exact same event
        boolean claim2 = idempotencyGuard.tryClaim(consumerTwo, eventId);
        assertThat(claim2).isTrue();
        
        // Verifying it was inserted twice with different consumer names
        Integer count = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM processed_events WHERE event_id = ?", 
                Integer.class, 
                eventId
        );
        assertThat(count).isEqualTo(2);
    }
}
