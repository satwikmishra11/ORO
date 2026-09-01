package com.oro.common.event.inventory;

import java.util.UUID;

public record InventoryFailedV1(UUID orderId, String reason) {}
