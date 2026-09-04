package com.oro.order.api;

import com.oro.order.api.dto.CreateOrderRequest;
import com.oro.order.api.dto.OrderResponse;
import com.oro.order.service.OrderService;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public OrderResponse createOrder(@RequestBody CreateOrderRequest request) {
        return orderService.createOrder(request);
    }

    @GetMapping("/{id}")
    public OrderResponse getOrder(@PathVariable UUID id) {
        return orderService.getOrder(id);
    }

    private final StringRedisTemplate redisTemplate;

    @GetMapping("/{id}/status")
    public ResponseEntity<String> getOrderStatus(@PathVariable UUID id) {
        String json = redisTemplate.opsForValue().get("order-view:" + id);
        if (json == null) {
            // CQRS trade-off: The order might be saved in PostgreSQL but not yet propagated 
            // to the read model in Redis. We return 404 with a hint rather than falling back 
            // to Postgres to preserve strict read/write separation and performance.
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body("{\"error\": \"Order not found in read model. It may still be processing.\"}");
        }
        return ResponseEntity.ok()
                .header("Content-Type", "application/json")
                .body(json);
    }
}
