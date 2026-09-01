package com.oro.idempotency;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.UUID;

@Slf4j
@RequiredArgsConstructor
public class IdempotencyGuard {

    private final JdbcTemplate jdbcTemplate;

    private static final String INSERT_PROCESSED_EVENT = """
            INSERT INTO processed_events (event_id, consumer_name, processed_at)
            VALUES (?, ?, NOW())
            ON CONFLICT (event_id, consumer_name) DO NOTHING
            """;

    /**
     * Attempts to claim an event for processing by a specific consumer.
     * This relies on a native SQL INSERT ... ON CONFLICT DO NOTHING.
     * Must be called within the same transaction as the consumer's business logic.
     *
     * @param consumerName The distinct logical name of the consumer service/group.
     * @param eventId The unique identifier of the event.
     * @return true if the event was successfully claimed, false if it has already been processed by this consumer.
     */
    public boolean tryClaim(String consumerName, UUID eventId) {
        int rowsAffected = jdbcTemplate.update(INSERT_PROCESSED_EVENT, eventId, consumerName);
        if (rowsAffected > 0) {
            log.debug("Successfully claimed event {} for consumer {}", eventId, consumerName);
            return true;
        } else {
            log.warn("Idempotency Guard: Event {} has already been processed by consumer {}. Skipping.", eventId, consumerName);
            return false;
        }
    }
}
