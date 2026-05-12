package demo.outbox.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import demo.outbox.model.dto.CreateOrderRequest;
import demo.outbox.model.domain.Order;
import demo.outbox.model.domain.OrderRepository;
import demo.outbox.outbox.OutboxEvent;
import demo.outbox.outbox.OutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private static final String IDEMPOTENCY_KEY_PREFIX = "order:idempotency:";
    private static final Duration IDEMPOTENCY_TTL = Duration.ofHours(24);

    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    /**
     * Creates an order and writes an OutboxEvent in a single transaction.
     * Redis idempotency key prevents duplicate orders on client retry.
     */
    @Transactional
    public Order createOrder(CreateOrderRequest request) {
        String idempotencyKey = IDEMPOTENCY_KEY_PREFIX + request.idempotencyKey();

        // Check for duplicate request
        String existingOrderId = redisTemplate.opsForValue().get(idempotencyKey);
        if (existingOrderId != null) {
            log.info("Duplicate request detected, returning existing order {}", existingOrderId);
            return orderRepository.findById(UUID.fromString(existingOrderId))
                    .orElseThrow(() -> new IllegalStateException("Idempotency cache inconsistency"));
        }

        // Create order
        Order order = Order.create(request.customerId(), request.amount());
        orderRepository.save(order);

        // Write outbox event in same transaction — guaranteed delivery
        OutboxEvent outboxEvent = OutboxEvent.of(
                "Order",
                order.getId().toString(),
                "OrderCreated",
                buildPayload(order)
        );
        outboxRepository.save(outboxEvent);

        // Store idempotency key in Redis (best-effort, not critical for correctness)
        redisTemplate.opsForValue().set(idempotencyKey, order.getId().toString(), IDEMPOTENCY_TTL);

        log.info("Created order {} for customer {}", order.getId(), request.customerId());
        return order;
    }

    @Transactional
    public Order confirmOrder(UUID orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        order.confirm();

        OutboxEvent outboxEvent = OutboxEvent.of(
                "Order",
                order.getId().toString(),
                "OrderConfirmed",
                buildPayload(order)
        );
        outboxRepository.save(outboxEvent);

        log.info("Confirmed order {}", orderId);
        return order;
    }

    @SneakyThrows
    private String buildPayload(Order order) {
        return objectMapper.writeValueAsString(Map.of(
                "orderId", order.getId(),
                "customerId", order.getCustomerId(),
                "amount", order.getAmount(),
                "status", order.getStatus()
        ));
    }
}
