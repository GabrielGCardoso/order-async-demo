package com.example.order_async_demo.integration;

import com.example.order_async_demo.config.OrderTopics;
import com.example.order_async_demo.model.OrderCreatedEvent;
import com.example.order_async_demo.model.OrderRequest;
import com.github.tomakehurst.wiremock.WireMockServer;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Tag("integration")
@Testcontainers
@ExtendWith(OutputCaptureExtension.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OrderFlowIntegrationTest {

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.5.0")
    );

    static final WireMockServer wireMock = new WireMockServer(wireMockConfig().dynamicPort());

    static {
        wireMock.start();
    }

    @Autowired
    TestRestTemplate restTemplate;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        createTopics(kafka.getBootstrapServers());
        registry.add("payment.service.url", wireMock::baseUrl);
    }

    @AfterAll
    static void stopWireMock() {
        wireMock.stop();
    }

    @BeforeEach
    void stubPayments() {
        wireMock.resetAll();

        wireMock.stubFor(post(urlPathEqualTo("/payments"))
                .withRequestBody(matchingJsonPath("$[?(@.amount > 100)]"))
                .atPriority(1)
                .willReturn(aResponse()
                        .withStatus(500)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"error\":\"Payment declined\"}")));

        wireMock.stubFor(post(urlPathEqualTo("/payments"))
                .atPriority(10)
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"status\":\"approved\"}")));
    }

    @Test
    void createOrder_whenAmountIsWithinLimit_chargesPaymentOnce(CapturedOutput output) {
        String orderId = UUID.randomUUID().toString();

        ResponseEntity<String> response = restTemplate.postForEntity(
                "/orders",
                new OrderRequest(orderId, "customer-1", new BigDecimal("50.00")),
                String.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                wireMock.verify(1, postRequestedFor(urlPathEqualTo("/payments"))
                        .withRequestBody(matchingJsonPath("$.orderId", equalTo(orderId))))
        );

        assertSuccessfulProcessingLogged(output, orderId);
    }

    @Test
    void createOrder_whenAmountExceedsLimit_routesMessageToDlq(CapturedOutput output) {
        String orderId = UUID.randomUUID().toString();

        ResponseEntity<String> response = restTemplate.postForEntity(
                "/orders",
                new OrderRequest(orderId, "customer-1", new BigDecimal("121.00")),
                String.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);

        List<ConsumerRecord<String, OrderCreatedEvent>> records = new ArrayList<>();
        try (KafkaConsumer<String, OrderCreatedEvent> consumer = dlqConsumer()) {
            consumer.subscribe(List.of(OrderTopics.DLQ));
            await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(records::add);
                assertThat(records)
                        .extracting(ConsumerRecord::value)
                        .extracting(OrderCreatedEvent::orderId)
                        .contains(orderId);
            });
        }

        assertRetrySequenceLogged(output, orderId);
    }

    private static void assertSuccessfulProcessingLogged(CapturedOutput output, String orderId) {
        String logsForOrder = logsForOrder(output, orderId);

        assertThat(logsForOrder).containsSubsequence(
                "topic=" + OrderTopics.CREATE,
                "attempt=1",
                "Order processed successfully"
        );
        assertThat(logsForOrder).doesNotContain(
                "attempt=2",
                "attempt=3",
                "attempt=4",
                "attempt=5",
                "DLQ RECEIVED",
                "topic=" + OrderTopics.retry(2_000),
                "topic=" + OrderTopics.retry(4_000),
                "topic=" + OrderTopics.retry(8_000),
                "topic=" + OrderTopics.retry(16_000)
        );
    }

    private static void assertRetrySequenceLogged(CapturedOutput output, String orderId) {
        assertThat(logsForOrder(output, orderId)).containsSubsequence(
                "topic=" + OrderTopics.CREATE,
                "attempt=1",
                "topic=" + OrderTopics.retry(2_000),
                "attempt=2",
                "topic=" + OrderTopics.retry(4_000),
                "attempt=3",
                "topic=" + OrderTopics.retry(8_000),
                "attempt=4",
                "topic=" + OrderTopics.retry(16_000),
                "attempt=5",
                "DLQ RECEIVED"
        );
    }

    private static String logsForOrder(CapturedOutput output, String orderId) {
        return output.getOut().lines()
                .filter(line -> line.contains(orderId))
                .collect(Collectors.joining(System.lineSeparator()));
    }

    private static KafkaConsumer<String, OrderCreatedEvent> dlqConsumer() {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "order-flow-it-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class,
                JsonDeserializer.TRUSTED_PACKAGES, "*",
                JsonDeserializer.VALUE_DEFAULT_TYPE, OrderCreatedEvent.class.getName()
        );
        return new KafkaConsumer<>(props);
    }

    /**
     * Matches {@code scripts/kafka-topics/topics.js}. The app sets
     * {@code autoCreateTopics = false} on {@code @RetryableTopic}.
     */
    private static void createTopics(String bootstrapServers) {
        List<NewTopic> topics = List.of(
                new NewTopic(OrderTopics.CREATE, 2, (short) 1),
                new NewTopic(OrderTopics.retry(2_000), 2, (short) 1),
                new NewTopic(OrderTopics.retry(4_000), 2, (short) 1),
                new NewTopic(OrderTopics.retry(8_000), 2, (short) 1),
                new NewTopic(OrderTopics.retry(16_000), 2, (short) 1),
                new NewTopic(OrderTopics.DLQ, 1, (short) 1)
        );

        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
        )) {
            admin.createTopics(topics).all().get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create Kafka topics for integration tests", e);
        }
    }
}
