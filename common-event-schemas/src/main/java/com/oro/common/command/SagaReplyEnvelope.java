package com.oro.common.command;

import java.time.Instant;
import java.util.UUID;

public record SagaReplyEnvelope<T>(
        UUID sagaId,
        String replyType,
        Instant occurredAt,
        String version,
        T payload
) {
    public static <T> SagaReplyEnvelope<T> create(UUID sagaId, String replyType, String version, T payload) {
        return new SagaReplyEnvelope<>(
                sagaId,
                replyType,
                Instant.now(),
                version,
                payload
        );
    }
}
