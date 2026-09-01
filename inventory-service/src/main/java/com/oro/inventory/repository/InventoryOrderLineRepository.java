package com.oro.inventory.repository;

import com.oro.inventory.domain.InventoryOrderLine;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public interface InventoryOrderLineRepository extends JpaRepository<InventoryOrderLine, UUID> {
    List<InventoryOrderLine> findByOrderId(UUID orderId);
}
