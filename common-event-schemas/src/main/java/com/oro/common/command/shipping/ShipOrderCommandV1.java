package com.oro.common.command.shipping;

import java.util.UUID;

public record ShipOrderCommandV1(
        UUID orderId,
        String shippingAddress
) {}
