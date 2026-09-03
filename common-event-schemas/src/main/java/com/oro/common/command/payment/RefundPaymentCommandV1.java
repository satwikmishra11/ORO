package com.oro.common.command.payment;

import java.math.BigDecimal;
import java.util.UUID;

public record RefundPaymentCommandV1(
        UUID orderId,
        UUID customerId,
        BigDecimal amount,
        String reason
) {}
