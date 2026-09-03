package com.oro.common.event.payment;

import java.util.UUID;

public record PaymentRefundedV1(UUID orderId, UUID paymentId) {}
