package com.oro.order.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oro.common.event.EventEnvelope;
import com.oro.common.event.order.OrderCreatedV1;
import com.oro.order.api.dto.CreateOrderRequest;
import com.oro.order.api.dto.OrderItemResponse;
import com.oro.order.api.dto.OrderResponse;
import com.oro.order.domain.*;
import com.oro.order.repository.OrderRepository;
import com.oro.outbox.domain.OutboxEvent;
import com.oro.outbox.domain.OutboxStatus;
import com.oro.outbox.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;
    private final com.oro.order.saga.SagaOrchestrator sagaOrchestrator;
    
    @org.springframework.beans.factory.annotation.Value("${saga.mode:CHOREOGRAPHY}")
    private String sagaMode;

    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) {
        Order order = new Order();
        order.setCustomerId(request.getCustomerId());
        order.setShippingAddress(request.getShippingAddress());
        order.setStatus(OrderStatus.CREATED);

        BigDecimal total = BigDecimal.ZERO;
        if (request.getItems() != null) {
            for (var itemReq : request.getItems()) {
                OrderItem item = new OrderItem();
                item.setProductId(itemReq.getProductId());
                item.setQuantity(itemReq.getQuantity());
                item.setUnitPrice(itemReq.getUnitPrice());
                order.addItem(item);
                
                BigDecimal itemTotal = itemReq.getUnitPrice().multiply(BigDecimal.valueOf(itemReq.getQuantity()));
                total = total.add(itemTotal);
            }
        }
        order.setTotalAmount(total);

        Order savedOrder = orderRepository.saveAndFlush(order);

        OrderResponse response = mapToResponse(savedOrder);
        
        if ("ORCHESTRATION".equalsIgnoreCase(sagaMode)) {
            sagaOrchestrator.startSaga(savedOrder);
        } else {
            List<OrderCreatedV1.OrderItem> eventItems = savedOrder.getItems().stream()
                    .map(i -> new OrderCreatedV1.OrderItem(i.getProductId(), i.getQuantity(), i.getUnitPrice()))
                    .collect(Collectors.toList());
                    
            OrderCreatedV1 orderCreated = new OrderCreatedV1(
                    savedOrder.getId(),
                    savedOrder.getCustomerId(),
                    eventItems,
                    savedOrder.getTotalAmount(),
                    savedOrder.getShippingAddress()
            );
            
            EventEnvelope<OrderCreatedV1> envelope = EventEnvelope.create(
                    "OrderCreated",
                    savedOrder.getId().toString(),
                    "v1",
                    orderCreated
            );
            
            try {
                String payload = objectMapper.writeValueAsString(envelope);
                
                OutboxEvent outboxEvent = new OutboxEvent();
                outboxEvent.setAggregateType("Order");
                outboxEvent.setAggregateId(savedOrder.getId().toString());
                outboxEvent.setEventType("OrderCreated");
                outboxEvent.setPayload(payload);
                outboxEvent.setStatus(OutboxStatus.PENDING);
                
                outboxEventRepository.save(outboxEvent);
            } catch (JsonProcessingException e) {
                throw new RuntimeException("Failed to serialize order event", e);
            }
        }

        return response;
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID id) {
        Order order = orderRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Order not found: " + id));
        return mapToResponse(order);
    }

    private OrderResponse mapToResponse(Order order) {
        return OrderResponse.builder()
                .id(order.getId())
                .customerId(order.getCustomerId())
                .totalAmount(order.getTotalAmount())
                .status(order.getStatus())
                .createdAt(order.getCreatedAt())
                .updatedAt(order.getUpdatedAt())
                .items(order.getItems().stream().map(item -> 
                        OrderItemResponse.builder()
                                .id(item.getId())
                                .productId(item.getProductId())
                                .quantity(item.getQuantity())
                                .unitPrice(item.getUnitPrice())
                                .build()
                ).collect(Collectors.toList()))
                .build();
    }
}
