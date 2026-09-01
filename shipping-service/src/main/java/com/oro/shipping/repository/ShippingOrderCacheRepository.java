package com.oro.shipping.repository;

import com.oro.shipping.domain.ShippingOrderCache;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public interface ShippingOrderCacheRepository extends JpaRepository<ShippingOrderCache, UUID> {
}
