package com.oro.order.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.order.api.dto.CreateOrderItemRequest;
import com.oro.order.api.dto.CreateOrderRequest;
import com.oro.order.api.dto.OrderResponse;
import com.oro.order.domain.Order;
import com.oro.order.domain.OrderStatus;
import com.oro.order.repository.OrderRepository;
import com.oro.order.saga.SagaOrchestrator;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.repository.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class OrderServiceTest {

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private ObjectMapper objectMapper;

    @Mock
    private SagaOrchestrator sagaOrchestrator;

    @InjectMocks
    private OrderService orderService;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(orderService, "sagaMode", "CHOREOGRAPHY");
    }

    @Test
    void shouldCreateOrderAndPublishToOutboxInChoreographyMode() throws Exception {
        // Arrange
        CreateOrderRequest request = new CreateOrderRequest();
        request.setCustomerId(UUID.randomUUID());
        request.setShippingAddress("123 Main St");
        
        CreateOrderItemRequest item = new CreateOrderItemRequest();
        item.setProductId(UUID.randomUUID());
        item.setQuantity(2);
        item.setUnitPrice(BigDecimal.valueOf(50.0));
        request.setItems(List.of(item));

        Order savedOrder = new Order();
        savedOrder.setId(UUID.randomUUID());
        savedOrder.setCustomerId(request.getCustomerId());
        savedOrder.setTotalAmount(BigDecimal.valueOf(100.0));
        savedOrder.setStatus(OrderStatus.CREATED);

        when(orderRepository.saveAndFlush(any(Order.class))).thenReturn(savedOrder);
        when(objectMapper.writeValueAsString(any())).thenReturn("{\"dummy\":\"json\"}");

        // Act
        OrderResponse response = orderService.createOrder(request);

        // Assert
        assertThat(response).isNotNull();
        assertThat(response.getId()).isEqualTo(savedOrder.getId());
        
        verify(orderRepository).saveAndFlush(any(Order.class));
        
        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        
        OutboxEvent outboxEvent = outboxCaptor.getValue();
        assertThat(outboxEvent.getAggregateType()).isEqualTo("Order");
        assertThat(outboxEvent.getEventType()).isEqualTo("OrderCreated");
        assertThat(outboxEvent.getPayload()).isEqualTo("{\"dummy\":\"json\"}");
        
        verifyNoInteractions(sagaOrchestrator);
    }

    @Test
    void shouldCreateOrderAndStartSagaInOrchestrationMode() {
        // Arrange
        ReflectionTestUtils.setField(orderService, "sagaMode", "ORCHESTRATION");
        
        CreateOrderRequest request = new CreateOrderRequest();
        request.setCustomerId(UUID.randomUUID());

        Order savedOrder = new Order();
        savedOrder.setId(UUID.randomUUID());
        savedOrder.setCustomerId(request.getCustomerId());
        savedOrder.setStatus(OrderStatus.CREATED);

        when(orderRepository.saveAndFlush(any(Order.class))).thenReturn(savedOrder);

        // Act
        orderService.createOrder(request);

        // Assert
        verify(orderRepository).saveAndFlush(any(Order.class));
        verify(sagaOrchestrator).startSaga(savedOrder);
        verifyNoInteractions(outboxEventRepository);
    }
}
