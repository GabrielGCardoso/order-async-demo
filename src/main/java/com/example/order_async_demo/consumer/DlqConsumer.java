package com.example.order_async_demo.consumer;

import com.example.order_async_demo.config.OrderTopics;
import com.example.order_async_demo.model.OrderCreatedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class DlqConsumer {

    @KafkaListener(
            topics = OrderTopics.DLQ,
            groupId = "order-dlq-group"
    )
    public void consume(OrderCreatedEvent event) {

        log.error(
                "DLQ RECEIVED -> orderId={} eventId={}",
                event.orderId(),
                event.eventId()
        );
    }
}
