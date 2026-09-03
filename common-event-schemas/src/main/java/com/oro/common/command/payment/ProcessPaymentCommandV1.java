package com.oro.common.command.payment;

import java.math.BigDecimal;
import java.util.UUID;

public record ProcessPaymentCommandV1(
        UUID orderId,
        UUID customerId,
        BigDecimal amount
) {}
