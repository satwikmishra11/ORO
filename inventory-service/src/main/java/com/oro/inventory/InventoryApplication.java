package com.oro.inventory;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@SpringBootApplication
@EntityScan(basePackages = {"com.oro.inventory.domain", "com.oro.outbox.domain", "com.oro.idempotency"})
@EnableJpaRepositories(basePackages = {"com.oro.inventory.repository", "com.oro.outbox.repository"})
public class InventoryApplication {

    public static void main(String[] args) {
        SpringApplication.run(InventoryApplication.class, args);
    }
}
