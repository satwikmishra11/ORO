package com.oro.shipping;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@SpringBootApplication
@EntityScan(basePackages = {"com.oro.shipping.domain", "com.oro.outbox.domain", "com.oro.idempotency"})
@EnableJpaRepositories(basePackages = {"com.oro.shipping.repository", "com.oro.outbox.repository"})
public class ShippingApplication {
    public static void main(String[] args) {
        SpringApplication.run(ShippingApplication.class, args);
    }
}
