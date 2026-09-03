package com.oro.order.saga;

public enum SagaStep {
    PROCESS_PAYMENT,
    RESERVE_INVENTORY,
    SHIP_ORDER,
    COMPENSATE_INVENTORY,
    COMPENSATE_PAYMENT,
    END
}
