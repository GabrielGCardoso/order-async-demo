package com.example.order_async_demo.client;

import com.example.order_async_demo.model.OrderCreatedEvent;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.math.BigDecimal;

@Component
public class PaymentClient {

    private final RestClient restClient;

    public PaymentClient(RestClient paymentRestClient) {
        this.restClient = paymentRestClient;
    }

    public void process(OrderCreatedEvent event) {
        try {
            restClient.post()
                    .uri("/payments")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(new PaymentRequest(event.orderId(), event.customerId(), event.amount()))
                    .retrieve()
                    .toBodilessEntity();
        } catch (RestClientException e) {
            throw new PaymentProcessingException(
                    "Payment processing failed for order " + event.orderId(),
                    e
            );
        }
    }

    public record PaymentRequest(String orderId, String customerId, BigDecimal amount) {
    }
}
