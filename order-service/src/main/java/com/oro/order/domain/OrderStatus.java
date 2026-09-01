package com.oro.order.domain;

public enum OrderStatus {
    CREATED, 
    PAYMENT_PENDING, 
    PAYMENT_FAILED, 
    INVENTORY_PENDING, 
    INVENTORY_FAILED, 
    SHIPPED, 
    CANCELLED, 
    COMPLETED
}
