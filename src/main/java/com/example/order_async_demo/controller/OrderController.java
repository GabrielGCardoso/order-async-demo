package com.example.order_async_demo.controller;

import com.example.order_async_demo.model.OrderCreatedEvent;
import com.example.order_async_demo.model.OrderRequest;
import com.example.order_async_demo.producer.OrderProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.HttpStatus;

import java.util.Map;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderProducer orderProducer;

    public OrderController(OrderProducer orderProducer) {
        this.orderProducer = orderProducer;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public ResponseEntity<Map<String, String>> createOrder(
            @RequestBody OrderRequest request
    ) {
        OrderCreatedEvent event =
                OrderCreatedEvent.from(request);

        orderProducer.send(event);

        Map<String, String> response = Map.of("status", "successful");
        return ResponseEntity.ok(response);
    }
}