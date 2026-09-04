package com.oro.shipping.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.repository.OutboxEventRepository;
import com.oro.shipping.domain.Shipment;
import com.oro.shipping.domain.ShippingOrderCache;
import com.oro.shipping.repository.ShipmentRepository;
import com.oro.shipping.repository.ShippingOrderCacheRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class ShippingServiceTest {

    @Mock
    private ShipmentRepository shipmentRepository;

    @Mock
    private ShippingOrderCacheRepository shippingOrderCacheRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private ObjectMapper objectMapper;

    @InjectMocks
    private ShippingService shippingService;

    @Test
    void shouldShipOrderWhenAddressIsValid() throws Exception {
        // Arrange
        UUID orderId = UUID.randomUUID();

        ShippingOrderCache cache = new ShippingOrderCache();
        cache.setOrderId(orderId);
        cache.setShippingAddress("123 Main St");
        when(shippingOrderCacheRepository.findById(orderId)).thenReturn(Optional.of(cache));

        when(objectMapper.writeValueAsString(any())).thenReturn("{\"dummy\":\"json\"}");

        // Act
        shippingService.processInventoryReserved(orderId);

        // Assert
        ArgumentCaptor<Shipment> shipmentCaptor = ArgumentCaptor.forClass(Shipment.class);
        verify(shipmentRepository).save(shipmentCaptor.capture());
        assertThat(shipmentCaptor.getValue().getStatus()).isEqualTo("SHIPPED");

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("ShipmentCreated");
    }

    @Test
    void shouldFailShipmentWhenAddressIsInvalid() throws Exception {
        // Arrange
        UUID orderId = UUID.randomUUID();

        ShippingOrderCache cache = new ShippingOrderCache();
        cache.setOrderId(orderId);
        cache.setShippingAddress("INVALID ADDRESS");
        when(shippingOrderCacheRepository.findById(orderId)).thenReturn(Optional.of(cache));

        when(objectMapper.writeValueAsString(any())).thenReturn("{\"dummy\":\"json\"}");

        // Act
        shippingService.processInventoryReserved(orderId);

        // Assert
        verify(shipmentRepository, never()).save(any(Shipment.class));

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("ShipmentFailed");
    }
    
    @Test
    void shouldThrowExceptionWhenOrderNotCached() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        when(shippingOrderCacheRepository.findById(orderId)).thenReturn(Optional.empty());

        // Act & Assert
        assertThatThrownBy(() -> shippingService.processInventoryReserved(orderId))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Order details not yet cached for shipping");
    }
}
