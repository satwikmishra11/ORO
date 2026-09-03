package com.oro.common.command.inventory;

import java.util.UUID;

public record ReleaseInventoryCommandV1(
        UUID orderId
) {}
