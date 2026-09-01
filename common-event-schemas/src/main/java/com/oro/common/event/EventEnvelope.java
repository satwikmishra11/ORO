package com.oro.common.event;

import java.time.Instant;
import java.util.UUID;

public record EventEnvelope<T>(
    UUID eventId,
    String eventType,
    String aggregateId,
    Instant occurredAt,
    String version,
    T payload
) {
    public static <T> EventEnvelope<T> create(String eventType, String aggregateId, String version, T payload) {
        return new EventEnvelope<>(UUID.randomUUID(), eventType, aggregateId, Instant.now(), version, payload);
    }
}
