package com.oro.common.event.payment;

import java.util.UUID;

public record PaymentFailedV1(UUID orderId, String reason) {}
