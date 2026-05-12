package demo.outbox;

import demo.outbox.model.dto.CreateOrderRequest;
import demo.outbox.model.domain.Order;
import demo.outbox.model.domain.OrderStatus;
import demo.outbox.outbox.OutboxRepository;
import demo.outbox.service.OrderService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class OrderServiceIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @Container
    @SuppressWarnings("resource")
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine")
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired
    private OrderService orderService;

    @Autowired
    private OutboxRepository outboxRepository;

    @Test
    void createOrder_shouldPersistOrderAndOutboxEventInSameTransaction() {
        // given
        CreateOrderRequest request = new CreateOrderRequest(
                "customer-123",
                new BigDecimal("99.99"),
                UUID.randomUUID().toString()
        );

        // when
        Order order = orderService.createOrder(request);

        // then
        assertThat(order.getId()).isNotNull();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.PENDING);

        // Outbox event must be written in same TX
        var outboxEvents = outboxRepository.findUnpublished();
        assertThat(outboxEvents).hasSize(1);
        assertThat(outboxEvents.get(0).getEventType()).isEqualTo("OrderCreated");
        assertThat(outboxEvents.get(0).getAggregateId()).isEqualTo(order.getId().toString());
    }

    @Test
    void createOrder_withDuplicateIdempotencyKey_shouldReturnSameOrder() {
        // given
        String idempotencyKey = UUID.randomUUID().toString();
        CreateOrderRequest request = new CreateOrderRequest("customer-456", new BigDecimal("50.00"), idempotencyKey);

        // when
        Order first = orderService.createOrder(request);
        Order second = orderService.createOrder(request);

        // then - same order returned, not a duplicate
        assertThat(first.getId()).isEqualTo(second.getId());
    }

    @Test
    void confirmOrder_shouldTransitionToPendingAndWriteOutboxEvent() {
        // given
        CreateOrderRequest request = new CreateOrderRequest(
                "customer-789", new BigDecimal("200.00"), UUID.randomUUID().toString());
        Order order = orderService.createOrder(request);

        // when
        Order confirmed = orderService.confirmOrder(order.getId());

        // then
        assertThat(confirmed.getStatus()).isEqualTo(OrderStatus.CONFIRMED);

        var unpublished = outboxRepository.findUnpublished();
        assertThat(unpublished).anyMatch(e -> e.getEventType().equals("OrderConfirmed"));
    }
}
