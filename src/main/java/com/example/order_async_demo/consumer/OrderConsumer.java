package com.example.order_async_demo.consumer;

import com.example.order_async_demo.client.PaymentClient;
import com.example.order_async_demo.config.OrderTopics;
import com.example.order_async_demo.model.OrderCreatedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.RetryTopicHeaders;
import org.springframework.kafka.retrytopic.SameIntervalTopicReuseStrategy;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

import java.nio.ByteBuffer;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderConsumer {

    private final PaymentClient paymentClient;

    @Value("${server.port:8080}")
    private String serverPort;

//    // Caso for usar sem o kafka config
//    @RetryableTopic(
//            attempts = "5",
//            // Delay fixo em milisegundos
//            backoff = @Backoff(delay = 2000),
//            dltTopicSuffix = "-dlq"
//    )

//    // Nesse caso ele vai criar topicos agrupados pelo tempo de espera ...retry-2000, ...retry-3000
//    @RetryableTopic(
//            attempts = "5",
//            backoff = @Backoff(
//                    delay = 2000,       // Intervalo inicial (2s)
//                    multiplier = 2.0,   // Multiplicador do exponencial
//                    maxDelay = 3000     // Tempo máximo de espera entre retries (3s)
//            ),
//            dltTopicSuffix = "-dlq"//,
//            // Evita criar os tópicos de retry em tempo de execução se você desativou a flag no broker
//            // autoCreateTopics = "false"
//    )

    // Forma com tempo fixo e menos topicos
    
    // Exponential backoff with custom topic names via OrderRetryTopicNamesProviderFactory:
    // order-create → order-2000-retry-create → order-3000-retry-create → order-dlq-create
    // Nao eh possivel um topico com nome fixo no retry por padrao para nao bloquear o consumer
    // Decisao -> https://github.com/spring-projects/spring-kafka/discussions/2639
    @RetryableTopic(
            attempts = "5",
            backoff = @Backoff(
                    delay = OrderTopics.RETRY_DELAY_INITIAL_MS,
                    multiplier = 2.0
                    //maxDelay = OrderTopics.RETRY_DELAY_MAX_MS
            ),
            // Isso faz com que todos do mesmo delay fiquem no mesmo topico
            sameIntervalTopicReuseStrategy = SameIntervalTopicReuseStrategy.SINGLE_TOPIC,
            // Evita criar os tópicos de retry em tempo de execução se você desativou a flag no broker
            autoCreateTopics = "false"
    )
    @KafkaListener(
            topics = OrderTopics.CREATE,
            groupId = "order-processing-group"
    )
    public void consume(
            OrderCreatedEvent event,
            ConsumerRecord<String, OrderCreatedEvent> record
    ) {
        // KafkaHeaders.DELIVERY_ATTEMPT é o retry em memória do container
        // (sempre 1 com @RetryableTopic). retry_topic-attempts incrementa
        // a cada republicação: tópico principal=1, retry=2..n, depois DLQ.
        int attempt = retryAttempt(record);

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

        // Gateway de pagamento (WireMock no Docker / nos testes).
        // Amount > 100 → 500, o que dispara retry + DLQ.
        paymentClient.process(event);

        // Ao chegar ao final do metodo sem exception o ack é acionado
        // quando usado a config spring.kafka.listener.ack-mode=record
        log.info(
                "Order processed successfully. orderId={}",
                event.orderId()
        );
    }

    private static int retryAttempt(ConsumerRecord<?, ?> record) {
        Header header = record.headers().lastHeader(RetryTopicHeaders.DEFAULT_HEADER_ATTEMPTS);
        if (header == null) {
            return 1;
        }
        byte[] value = header.value();
        if (value.length == Byte.BYTES) {
            return value[0];
        }
        if (value.length == Integer.BYTES) {
            return ByteBuffer.wrap(value).getInt();
        }
        return 1;
    }
}