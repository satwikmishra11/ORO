package com.oro.inventory.repository;

import com.oro.inventory.domain.ProductStock;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public interface ProductStockRepository extends JpaRepository<ProductStock, UUID> {
    
    Optional<ProductStock> findByProductId(UUID productId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<ProductStock> findByProductIdForUpdate(UUID productId);
}
