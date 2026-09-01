package com.oro.inventory.domain;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.UUID;

@Entity
@Table(name = "product_stock")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ProductStock {
    @Id
    private UUID productId;

    private int availableQty;

    private int reservedQty;

    // We will use pessimistic locking on queries instead of optimistic locking per Phase 5 prompt decision.
    // However, I'm omitting @Version to ensure we truly rely on pessimistic locking in the DB.
    // Trade-off: Pessimistic locking (SELECT FOR UPDATE) blocks concurrent transactions at the DB level,
    // guaranteeing no dirty reads but potentially reducing throughput compared to Optimistic locking (@Version),
    // which throws an exception that must be retried by the application.
}
