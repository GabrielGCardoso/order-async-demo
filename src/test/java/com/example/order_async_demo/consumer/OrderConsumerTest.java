package com.example.order_async_demo.consumer;

import com.example.order_async_demo.config.OrderTopics;
import com.example.order_async_demo.model.OrderCreatedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderConsumerTest {

    private OrderConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new OrderConsumer();
        // Server port apenas para a variável do log
        ReflectionTestUtils.setField(consumer, "serverPort", "8080");
    }

    @Test
    void consume_whenAmountIsAtMost100_completesWithoutError() {
        OrderCreatedEvent event = orderEvent(new BigDecimal("100.00"));
        ConsumerRecord<String, OrderCreatedEvent> record = record(event);

        assertThatCode(() -> consumer.consume(event, record, 1))
                .doesNotThrowAnyException();
    }

    @Test
    void consume_whenAmountExceeds100_throwsFakeProcessingError() {
        OrderCreatedEvent event = orderEvent(new BigDecimal("100.01"));
        ConsumerRecord<String, OrderCreatedEvent> record = record(event);

        assertThatThrownBy(() -> consumer.consume(event, record, 2))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Fake processing error");
    }

    private static OrderCreatedEvent orderEvent(BigDecimal amount) {
        return new OrderCreatedEvent(
                UUID.randomUUID().toString(),
                "ORDER_CREATED",
                Instant.now(),
                "order-1",
                "customer-1",
                amount
        );
    }

    private static ConsumerRecord<String, OrderCreatedEvent> record(OrderCreatedEvent event) {
        return new ConsumerRecord<>(OrderTopics.CREATE, 0, 42L, event.orderId(), event);
    }
}
