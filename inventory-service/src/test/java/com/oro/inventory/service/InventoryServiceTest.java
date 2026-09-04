package com.oro.inventory.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.inventory.domain.InventoryOrderLine;
import com.oro.inventory.domain.ProductStock;
import com.oro.inventory.repository.InventoryOrderLineRepository;
import com.oro.inventory.repository.ProductStockRepository;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.repository.OutboxEventRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class InventoryServiceTest {

    @Mock
    private ProductStockRepository productStockRepository;

    @Mock
    private InventoryOrderLineRepository inventoryOrderLineRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private ObjectMapper objectMapper;

    @InjectMocks
    private InventoryService inventoryService;

    @Test
    void shouldReserveInventoryWhenStockIsSufficient() throws Exception {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();

        InventoryOrderLine line = new InventoryOrderLine();
        line.setProductId(productId);
        line.setQuantity(5);
        when(inventoryOrderLineRepository.findByOrderId(orderId)).thenReturn(List.of(line));

        ProductStock stock = new ProductStock();
        stock.setProductId(productId);
        stock.setAvailableQty(10);
        stock.setReservedQty(0);
        when(productStockRepository.findByProductIdForUpdate(productId)).thenReturn(Optional.of(stock));

        when(objectMapper.writeValueAsString(any())).thenReturn("{\"dummy\":\"json\"}");

        // Act
        inventoryService.processPaymentCompleted(orderId);

        // Assert
        assertThat(stock.getAvailableQty()).isEqualTo(5);
        assertThat(stock.getReservedQty()).isEqualTo(5);
        verify(productStockRepository, times(2)).findByProductIdForUpdate(productId); // Once for check, once for update (in current implementation)
        verify(productStockRepository).save(stock);

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("InventoryReserved");
    }

    @Test
    void shouldFailReservationWhenStockIsInsufficient() throws Exception {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();

        InventoryOrderLine line = new InventoryOrderLine();
        line.setProductId(productId);
        line.setQuantity(15); // Require 15
        when(inventoryOrderLineRepository.findByOrderId(orderId)).thenReturn(List.of(line));

        ProductStock stock = new ProductStock();
        stock.setProductId(productId);
        stock.setAvailableQty(10); // Only 10 available
        stock.setReservedQty(0);
        when(productStockRepository.findByProductIdForUpdate(productId)).thenReturn(Optional.of(stock));

        when(objectMapper.writeValueAsString(any())).thenReturn("{\"dummy\":\"json\"}");

        // Act
        inventoryService.processPaymentCompleted(orderId);

        // Assert
        // We shouldn't save the stock because it failed
        verify(productStockRepository, never()).save(any(ProductStock.class));

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("InventoryFailed");
    }
}
