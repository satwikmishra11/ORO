package com.oro.payment.repository;

import com.oro.payment.domain.CustomerBalance;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public interface CustomerBalanceRepository extends JpaRepository<CustomerBalance, UUID> {
    
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<CustomerBalance> findByCustomerId(String customerId);
}
