package com.oro.common.event.shipping;

import java.util.UUID;

public record ShipmentCreatedV1(UUID orderId, UUID shipmentId) {}
