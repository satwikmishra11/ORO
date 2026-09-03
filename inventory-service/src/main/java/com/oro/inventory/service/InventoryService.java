package com.oro.inventory.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.inventory.InventoryFailedV1;
import com.oro.common.event.inventory.InventoryReleasedV1;
import com.oro.common.event.inventory.InventoryReservedV1;
import com.oro.inventory.domain.InventoryOrderLine;
import com.oro.inventory.domain.ProductStock;
import com.oro.inventory.repository.InventoryOrderLineRepository;
import com.oro.inventory.repository.ProductStockRepository;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.domain.OutboxStatus;
import com.oro.outbox.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryService {

    private final ProductStockRepository productStockRepository;
    private final InventoryOrderLineRepository inventoryOrderLineRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public void processPaymentCompleted(UUID orderId) {
        log.info("Processing inventory reservation for order: {}", orderId);
        
        List<InventoryOrderLine> orderLines = inventoryOrderLineRepository.findByOrderId(orderId);
        
        if (orderLines.isEmpty()) {
            log.error("No order lines found for order {}. Cannot process inventory reservation.", orderId);
            // Since this is a test/demo, we might fail or ignore. We will fail.
            emitFailed(orderId, "No order lines found");
            return;
        }

        try {
            // Sort to avoid deadlocks when locking multiple rows
            List<UUID> sortedProductIds = orderLines.stream()
                    .map(InventoryOrderLine::getProductId)
                    .sorted()
                    .distinct()
                    .toList();
            
            boolean allAvailable = true;
            for (UUID productId : sortedProductIds) {
                // This acquires the pessimistic lock in a deterministic order
                Optional<ProductStock> stockOpt = productStockRepository.findByProductIdForUpdate(productId);
                
                int requiredQty = orderLines.stream()
                        .filter(l -> l.getProductId().equals(productId))
                        .mapToInt(InventoryOrderLine::getQuantity)
                        .sum();
                        
                if (stockOpt.isEmpty() || stockOpt.get().getAvailableQty() < requiredQty) {
                    allAvailable = false;
                    break; // Wait, breaking early means we didn't lock the rest. But since we rollback or just don't save, it's fine.
                }
            }
            
            if (allAvailable) {
                for (InventoryOrderLine line : orderLines) {
                    ProductStock stock = productStockRepository.findByProductIdForUpdate(line.getProductId()).get();
                    stock.setAvailableQty(stock.getAvailableQty() - line.getQuantity());
                    stock.setReservedQty(stock.getReservedQty() + line.getQuantity());
                    productStockRepository.save(stock);
                }
                emitReserved(orderId);
            } else {
                emitFailed(orderId, "Insufficient stock for one or more items");
            }
        } catch (Exception e) {
            log.error("Error processing inventory reservation for order {}", orderId, e);
            throw e;
        }
    }

    @Transactional
    public void releaseReservation(UUID orderId) {
        log.info("Processing inventory release for order: {}", orderId);
        
        List<InventoryOrderLine> orderLines = inventoryOrderLineRepository.findByOrderId(orderId);
        if (orderLines.isEmpty()) {
            log.warn("No order lines found for order {}. Cannot release inventory.", orderId);
            return;
        }

        try {
            List<UUID> sortedProductIds = orderLines.stream()
                    .map(InventoryOrderLine::getProductId)
                    .sorted()
                    .distinct()
                    .toList();
            
            for (UUID productId : sortedProductIds) {
                ProductStock stock = productStockRepository.findByProductIdForUpdate(productId).orElse(null);
                if (stock != null) {
                    int releaseQty = orderLines.stream()
                            .filter(l -> l.getProductId().equals(productId))
                            .mapToInt(InventoryOrderLine::getQuantity)
                            .sum();
                    
                    stock.setAvailableQty(stock.getAvailableQty() + releaseQty);
                    stock.setReservedQty(stock.getReservedQty() - releaseQty);
                    productStockRepository.save(stock);
                }
            }
            
            emitReleased(orderId);
        } catch (Exception e) {
            log.error("Error processing inventory release for order {}", orderId, e);
            throw e;
        }
    }
    
    private void emitReleased(UUID orderId) {
        InventoryReleasedV1 payload = new InventoryReleasedV1(orderId);
        EventEnvelope<InventoryReleasedV1> envelope = EventEnvelope.create("InventoryReleased", orderId.toString(), "1.0", payload);
        saveOutboxEvent(orderId, "InventoryReleased", envelope);
    }
    
    private void emitFailed(UUID orderId, String reason) {
        InventoryFailedV1 payload = new InventoryFailedV1(orderId, reason);
        EventEnvelope<InventoryFailedV1> envelope = EventEnvelope.create("InventoryFailed", orderId.toString(), "1.0", payload);
        saveOutboxEvent(orderId, "InventoryFailed", envelope);
    }
    
    private void emitReserved(UUID orderId) {
        InventoryReservedV1 payload = new InventoryReservedV1(orderId);
        EventEnvelope<InventoryReservedV1> envelope = EventEnvelope.create("InventoryReserved", orderId.toString(), "1.0", payload);
        saveOutboxEvent(orderId, "InventoryReserved", envelope);
    }
    
    @Transactional
    public boolean processReserveCommandOrchestration(com.oro.common.command.inventory.ReserveInventoryCommandV1 cmd) {
        UUID orderId = cmd.orderId();
        log.info("Orchestration: Processing inventory reservation for order: {}", orderId);
        
        // Ensure lines exist
        List<InventoryOrderLine> existingLines = inventoryOrderLineRepository.findByOrderId(orderId);
        if (existingLines.isEmpty()) {
            for (var item : cmd.items()) {
                InventoryOrderLine line = new InventoryOrderLine();
                line.setId(UUID.randomUUID());
                line.setOrderId(orderId);
                line.setProductId(item.productId());
                line.setQuantity(item.quantity());
                inventoryOrderLineRepository.save(line);
                existingLines.add(line);
            }
        }

        try {
            List<UUID> sortedProductIds = existingLines.stream()
                    .map(InventoryOrderLine::getProductId)
                    .sorted()
                    .distinct()
                    .toList();
            
            boolean allAvailable = true;
            for (UUID productId : sortedProductIds) {
                Optional<ProductStock> stockOpt = productStockRepository.findByProductIdForUpdate(productId);
                
                int requiredQty = existingLines.stream()
                        .filter(l -> l.getProductId().equals(productId))
                        .mapToInt(InventoryOrderLine::getQuantity)
                        .sum();
                        
                if (stockOpt.isEmpty() || stockOpt.get().getAvailableQty() < requiredQty) {
                    allAvailable = false;
                    break;
                }
            }
            
            if (allAvailable) {
                for (InventoryOrderLine line : existingLines) {
                    ProductStock stock = productStockRepository.findByProductIdForUpdate(line.getProductId()).get();
                    stock.setAvailableQty(stock.getAvailableQty() - line.getQuantity());
                    stock.setReservedQty(stock.getReservedQty() + line.getQuantity());
                    productStockRepository.save(stock);
                }
                return true;
            } else {
                return false;
            }
        } catch (Exception e) {
            log.error("Error processing inventory reservation for order {}", orderId, e);
            throw e;
        }
    }
    
    @Transactional
    public void processReleaseCommandOrchestration(com.oro.common.command.inventory.ReleaseInventoryCommandV1 cmd) {
        releaseReservation(cmd.orderId()); // Reuse existing logic (without idempotency check because that's in consumer)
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
