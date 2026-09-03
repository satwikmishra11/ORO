package com.oro.common.command.inventory;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

public record ReserveInventoryCommandV1(
        UUID orderId,
        List<OrderItem> items
) {
    public record OrderItem(UUID productId, Integer quantity, BigDecimal unitPrice) {}
}
