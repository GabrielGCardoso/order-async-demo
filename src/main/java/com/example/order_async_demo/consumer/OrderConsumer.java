package com.example.order_async_demo.consumer;
import com.example.order_async_demo.model.OrderCreatedEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.SameIntervalTopicReuseStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Value;

@Slf4j
@Service
public class OrderConsumer {

    @Value("${server.port:8080}")
    private String serverPort;

//    // Caso for usar sem o kafka config
//    @RetryableTopic(
//            attempts = "5",
//            // Delay fixo em milisegundos
//            backoff = @Backoff(delay = 2000),
//            dltTopicSuffix = ".dlq"
//    )

//    // Nesse caso ele vai criar topicos agrupados pelo tempo de espera ...retry-2000, ...retry-3000
//    @RetryableTopic(
//            attempts = "5",
//            backoff = @Backoff(
//                    delay = 2000,       // Intervalo inicial (2s)
//                    multiplier = 2.0,   // Multiplicador do exponencial
//                    maxDelay = 3000     // Tempo máximo de espera entre retries (3s)
//            ),
//            dltTopicSuffix = ".dlq"//,
//            // Evita criar os tópicos de retry em tempo de execução se você desativou a flag no broker
//            // autoCreateTopics = "false"
//    )

    // Forma com tempo fixo e menos topicos
    @RetryableTopic(
            attempts = "5",
            backoff = @Backoff(delay = 2000), // Tempo fixo de 2 segundos
            sameIntervalTopicReuseStrategy = SameIntervalTopicReuseStrategy.SINGLE_TOPIC, // Força a usar apenas UM tópico transitório
            dltTopicSuffix = ".dlq",
            autoCreateTopics = "false"
    )
    @KafkaListener(
            topics = "orders.created",
            groupId = "order-processing-group"
    )
    public void consume(
            OrderCreatedEvent event,
            ConsumerRecord<String, OrderCreatedEvent> record,
            @Header(KafkaHeaders.DELIVERY_ATTEMPT) int attempt
    ) {

        // Simula o tempo de uma requisição/processamento
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Thread interrupted during sleep simulation", e);
        }

        // Se a key for a mesma a msg é enviada p/ msm partition
        log.info(
                "instance={} key={} partition={} topic={} attempt={} offset={} order={} customer={} amount={}",
                serverPort,
                record.key(),
                record.partition(),
                record.topic(),
                attempt,
                record.offset(),
                event.orderId(),
                event.customerId(),
                event.amount()
        );

        /*
         * Simular erro para testar retry + DLQ
         */
        if (event.amount().doubleValue() > 100) {
            throw new RuntimeException("Fake processing error");
        }

        // Ao chegar ao final do metodo sem exception o ack é acionado
        // quando usado a config spring.kafka.listener.ack-mode=record
        log.info(
                "Order processed successfully. orderId={}",
                event.orderId()
        );
    }
}