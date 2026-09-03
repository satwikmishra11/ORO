package com.oro.shipping.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.shipping.ShipmentCreatedV1;
import com.oro.common.event.shipping.ShipmentFailedV1;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.domain.OutboxStatus;
import com.oro.outbox.repository.OutboxEventRepository;
import com.oro.shipping.domain.Shipment;
import com.oro.shipping.domain.ShippingOrderCache;
import com.oro.shipping.repository.ShipmentRepository;
import com.oro.shipping.repository.ShippingOrderCacheRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class ShippingService {

    private final ShipmentRepository shipmentRepository;
    private final ShippingOrderCacheRepository shippingOrderCacheRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public void processInventoryReserved(UUID orderId) {
        log.info("Processing shipping for order: {}", orderId);
        
        // Ensure order is known
        ShippingOrderCache cache = shippingOrderCacheRepository.findById(orderId).orElse(null);
        if (cache == null) {
            log.warn("Order {} not found in shipping cache. Throwing exception to retry later...", orderId);
            throw new RuntimeException("Order details not yet cached for shipping");
        } else {
            log.info("Shipping to address: {}", cache.getShippingAddress());
            if (cache.getShippingAddress() != null && cache.getShippingAddress().toUpperCase().contains("INVALID")) {
                log.error("Invalid shipping address for order {}. Failing shipment.", orderId);
                ShipmentFailedV1 payload = new ShipmentFailedV1(orderId, "Invalid shipping address");
                EventEnvelope<ShipmentFailedV1> envelope = EventEnvelope.create("ShipmentFailed", orderId.toString(), "1.0", payload);
                saveOutboxEvent(orderId, "ShipmentFailed", envelope);
                return;
            }
        }

        // Simulate packing time
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // Save Shipment
        Shipment shipment = Shipment.builder()
                .orderId(orderId)
                .status("SHIPPED")
                .createdAt(Instant.now())
                .build();
        shipmentRepository.save(shipment);

        // Emit ShipmentCreatedV1
        ShipmentCreatedV1 payload = new ShipmentCreatedV1(orderId, orderId);
        EventEnvelope<ShipmentCreatedV1> envelope = EventEnvelope.create("ShipmentCreated", orderId.toString(), "1.0", payload);
        saveOutboxEvent(orderId, "ShipmentCreated", envelope);
    }
    
    @Transactional
    public boolean processShipOrderCommandOrchestration(UUID orderId, String shippingAddress) {
        log.info("Orchestration: Processing shipping for order: {}", orderId);
        
        log.info("Shipping to address: {}", shippingAddress);
        if (shippingAddress != null && shippingAddress.toUpperCase().contains("INVALID")) {
            log.error("Invalid shipping address for order {}. Failing shipment.", orderId);
            return false;
        }

        // Simulate packing time
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // Save Shipment
        Shipment shipment = Shipment.builder()
                .orderId(orderId)
                .status("SHIPPED")
                .createdAt(Instant.now())
                .build();
        shipmentRepository.save(shipment);
        
        return true;
    }
    
    private void saveOutboxEvent(UUID orderId, String eventType, Object envelope) {
        try {
            String payload = objectMapper.writeValueAsString(envelope);
            OutboxEvent outboxEvent = new OutboxEvent();
            outboxEvent.setAggregateType("Order");
            outboxEvent.setAggregateId(orderId.toString());
            outboxEvent.setEventType(eventType);
            outboxEvent.setPayload(payload);
            outboxEvent.setStatus(OutboxStatus.PENDING);
            outboxEventRepository.save(outboxEvent);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize {} event for order {}", eventType, orderId, e);
            throw new RuntimeException("Serialization error", e);
        }
    }
}
