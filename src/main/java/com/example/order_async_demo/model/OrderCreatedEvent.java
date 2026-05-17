package com.example.order_async_demo.model;


import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record OrderCreatedEvent(

        String eventId,
        String eventType,
        Instant timestamp,

        String orderId,
        String customerId,
        BigDecimal amount

) {

    public static OrderCreatedEvent from(OrderRequest request) {

        return new OrderCreatedEvent(
                UUID.randomUUID().toString(),
                "ORDER_CREATED",
                Instant.now(),
                request.orderId(),
                request.customerId(),
                request.amount()
        );
    }
}