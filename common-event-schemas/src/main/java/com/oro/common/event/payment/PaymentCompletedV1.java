package com.oro.common.event.payment;

import java.util.UUID;

public record PaymentCompletedV1(UUID orderId, UUID paymentId) {}
