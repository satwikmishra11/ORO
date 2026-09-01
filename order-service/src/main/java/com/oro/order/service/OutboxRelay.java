package com.oro.order.service;

import com.oro.order.domain.OutboxEvent;
import com.oro.order.domain.OutboxStatus;
import com.oro.order.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

@Service
@RequiredArgsConstructor
@Slf4j
public class OutboxRelay {

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    private static final int MAX_RETRIES = 3;
    private static final String TOPIC = "orders.events.v1";

    @Scheduled(fixedDelay = 500)
    @Transactional
    public void relayEvents() {
        List<OutboxEvent> events = outboxEventRepository.findPendingEventsForUpdate(100);
        if (events.isEmpty()) {
            return;
        }

        for (OutboxEvent event : events) {
            try {
                // Send synchronously to ensure ordered delivery and safe JPA entity modification
                kafkaTemplate.send(TOPIC, event.getAggregateId(), event.getPayload()).join();
                
                event.setStatus(OutboxStatus.PUBLISHED);
                event.setPublishedAt(Instant.now());
                log.debug("Successfully published event {} to Kafka", event.getId());
            } catch (Exception ex) {
                log.error("Failed to publish event {}", event.getId(), ex);
                event.setRetryCount(event.getRetryCount() + 1);
                if (event.getRetryCount() >= MAX_RETRIES) {
                    event.setStatus(OutboxStatus.DEAD_LETTER);
                }
            }
        }
    }
}
