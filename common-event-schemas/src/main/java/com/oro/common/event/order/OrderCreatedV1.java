package com.oro.common.event.order;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

public record OrderCreatedV1(
    UUID orderId,
    UUID customerId,
    List<OrderItem> items,
    BigDecimal totalAmount,
    String shippingAddress
) {
    public record OrderItem(UUID productId, Integer quantity, BigDecimal unitPrice) {}
}
