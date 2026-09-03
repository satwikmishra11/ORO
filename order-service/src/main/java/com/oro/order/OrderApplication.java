package com.oro.order;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@SpringBootApplication
@EnableScheduling
@EntityScan(basePackages = {"com.oro.order.domain", "com.oro.order.saga", "com.oro.outbox.domain"})
@EnableJpaRepositories(basePackages = {"com.oro.order.repository", "com.oro.order.saga", "com.oro.outbox.repository"})
public class OrderApplication {
    public static void main(String[] args) {
        SpringApplication.run(OrderApplication.class, args);
    }
}
