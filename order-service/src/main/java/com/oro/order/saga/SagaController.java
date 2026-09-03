package com.oro.order.saga;

import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/sagas")
@RequiredArgsConstructor
public class SagaController {

    private final SagaInstanceRepository sagaInstanceRepository;
    private final SagaLogRepository sagaLogRepository;

    @GetMapping("/{sagaId}")
    public SagaDetailsResponse getSagaDetails(@PathVariable UUID sagaId) {
        SagaInstance instance = sagaInstanceRepository.findById(sagaId)
                .orElseThrow(() -> new RuntimeException("Saga not found"));
        List<SagaLog> logs = sagaLogRepository.findBySagaIdOrderByTimestampAsc(sagaId);
        return new SagaDetailsResponse(instance, logs);
    }

    public record SagaDetailsResponse(SagaInstance instance, List<SagaLog> logs) {}
}
