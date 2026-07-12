package com.example.order_async_demo.producer;

import com.example.order_async_demo.config.OrderTopics;
import com.example.order_async_demo.model.OrderCreatedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void send(OrderCreatedEvent event) {

        log.info(
                "Sending event. orderId={} eventId={}",
                event.orderId(),
                event.eventId()
        );

        kafkaTemplate.send(
                OrderTopics.CREATE,
                event.orderId(),
                event
        );
    }
}