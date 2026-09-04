package com.oro.order.cqrs;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderView {
    
    private UUID orderId;
    private UUID customerId;
    private List<OrderItemView> items = new ArrayList<>();
    private BigDecimal totalAmount;
    private String status;
    private List<TimelineEvent> timeline = new ArrayList<>();
    private Instant lastUpdated;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderItemView {
        private UUID productId;
        private Integer quantity;
        private BigDecimal unitPrice;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class TimelineEvent {
        private String step;
        private Instant timestamp;
    }
}
