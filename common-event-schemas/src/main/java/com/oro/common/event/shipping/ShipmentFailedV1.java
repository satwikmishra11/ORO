package com.oro.common.event.shipping;

import java.util.UUID;

public record ShipmentFailedV1(UUID orderId, String reason) {}
