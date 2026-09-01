package com.oro.shipping.messaging;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.inventory.InventoryReservedV1;
import com.oro.idempotency.IdempotencyGuard;
import com.oro.shipping.service.ShippingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryReservedConsumer {

    private final ObjectMapper objectMapper;
    private final IdempotencyGuard idempotencyGuard;
    private final ShippingService shippingService;

    @KafkaListener(topics = "inventory.events.v1", groupId = "shipping-service-group")
    @Transactional
    public void consume(ConsumerRecord<String, String> record) {
        try {
            EventEnvelope<InventoryReservedV1> envelope = objectMapper.readValue(
                    record.value(), new TypeReference<>() {}
            );

            if (!"InventoryReserved".equals(envelope.getEventType())) {
                return;
            }

            if (!idempotencyGuard.tryClaim("shipping-inventory-reserved", envelope.getEventId())) {
                log.info("Event {} already processed by shipping-inventory-reserved. Skipping.", envelope.getEventId());
                return;
            }

            shippingService.processInventoryReserved(envelope.getPayload().orderId());
        } catch (Exception e) {
            log.error("Error processing InventoryReserved event", e);
            throw new RuntimeException(e);
        }
    }
}
