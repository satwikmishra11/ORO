package com.oro.shipping.messaging;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.order.OrderCreatedV1;
import com.oro.idempotency.IdempotencyGuard;
import com.oro.shipping.domain.ShippingOrderCache;
import com.oro.shipping.repository.ShippingOrderCacheRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderCreatedConsumer {

    private final ObjectMapper objectMapper;
    private final IdempotencyGuard idempotencyGuard;
    private final ShippingOrderCacheRepository shippingOrderCacheRepository;

    @KafkaListener(topics = "orders.events.v1", groupId = "shipping-service-group")
    @Transactional
    public void consume(ConsumerRecord<String, String> record) {
        try {
            EventEnvelope<OrderCreatedV1> envelope = objectMapper.readValue(
                    record.value(), new TypeReference<>() {}
            );

            if (!"OrderCreated".equals(envelope.getEventType())) {
                return;
            }

            if (!idempotencyGuard.tryClaim("shipping-order-created", envelope.getEventId())) {
                log.info("Event {} already processed by shipping-order-created. Skipping.", envelope.getEventId());
                return;
            }

            OrderCreatedV1 payload = envelope.getPayload();
            
            ShippingOrderCache cache = ShippingOrderCache.builder()
                    .orderId(payload.orderId())
                    .shippingAddress(payload.shippingAddress())
                    .build();
            shippingOrderCacheRepository.save(cache);
            
            log.info("Cached shipping address for order {}", payload.orderId());
        } catch (Exception e) {
            log.error("Error processing OrderCreated event", e);
            throw new RuntimeException(e);
        }
    }
}
