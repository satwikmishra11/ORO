package com.oro.order.saga;

public enum SagaStatus {
    PENDING,
    COMPLETED,
    TIMED_OUT,
    COMPENSATING,
    COMPENSATED,
    FAILED
}
