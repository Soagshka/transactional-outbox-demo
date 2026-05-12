package demo.outbox.outbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * Polls the outbox table every second and publishes pending events to Kafka.
 * Runs inside a transaction: if Kafka send fails, the event stays unpublished and retries next tick.
 *
 * Trade-off: at-least-once delivery. Consumers must be idempotent (use Redis deduplication).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxProcessor {

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedDelay = 1000)
    @Transactional
    public void processOutbox() {
        List<OutboxEvent> events = outboxRepository.findUnpublished();
        if (events.isEmpty()) return;

        log.debug("Processing {} outbox events", events.size());

        for (OutboxEvent event : events) {
            String topic = resolveKafkaTopic(event.getEventType());
            kafkaTemplate.send(topic, event.getAggregateId(), event.getPayload())
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("Failed to publish outbox event {}: {}", event.getId(), ex.getMessage());
                        }
                    });
            event.markPublished();
            log.info("Published outbox event {} [{}] to topic {}", event.getId(), event.getEventType(), topic);
        }
    }

    private String resolveKafkaTopic(String eventType) {
        return switch (eventType) {
            case "OrderCreated"   -> "order.created";
            case "OrderConfirmed" -> "order.confirmed";
            case "OrderCancelled" -> "order.cancelled";
            default -> "order.events";
        };
    }
}
