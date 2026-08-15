package com.example.order_async_demo.consumer;

import com.example.order_async_demo.client.PaymentClient;
import com.example.order_async_demo.client.PaymentProcessingException;
import com.example.order_async_demo.config.HttpClientConfig;
import com.example.order_async_demo.config.OrderTopics;
import com.example.order_async_demo.model.OrderCreatedEvent;
import com.github.tomakehurst.wiremock.junit5.WireMockRuntimeInfo;
import com.github.tomakehurst.wiremock.junit5.WireMockTest;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.stubFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@WireMockTest
class OrderConsumerTest {

    private OrderConsumer consumer;

    @BeforeEach
    void setUp(WireMockRuntimeInfo wmRuntimeInfo) {
        consumer = new OrderConsumer(new PaymentClient(HttpClientConfig.create(wmRuntimeInfo.getHttpBaseUrl())));
        //ReflectionTestUtils.setField(consumer, "serverPort", "8080");

        stubFor(post(urlPathEqualTo("/payments"))
                .withRequestBody(matchingJsonPath("$[?(@.amount > 100)]"))
                .atPriority(1)
                .willReturn(aResponse()
                        .withStatus(500)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"error\":\"Payment declined\"}")));

        stubFor(post(urlPathEqualTo("/payments"))
                .atPriority(10)
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"status\":\"approved\"}")));
    }

    @Test
    void consume_whenAmountIsAtMost100_completesWithoutError() {
        OrderCreatedEvent event = orderEvent(new BigDecimal("100.00"));
        ConsumerRecord<String, OrderCreatedEvent> record = record(event);

        assertThatCode(() -> consumer.consume(event, record))
                .doesNotThrowAnyException();
    }

    @Test
    void consume_whenAmountExceeds100_throwsPaymentProcessingError() {
        OrderCreatedEvent event = orderEvent(new BigDecimal("100.01"));
        ConsumerRecord<String, OrderCreatedEvent> record = record(event);

        assertThatThrownBy(() -> consumer.consume(event, record))
                .isInstanceOf(PaymentProcessingException.class)
                .hasMessageContaining("Payment processing failed");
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
