package com.example.order_async_demo.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

@Configuration
public class KafkaConfig {

    // Kafka consumer concurrency level - controls the number of parallel threads
    // processing messages. Set via application property kafka.concurrency.level
    // Default: 1 (sequential processing). Set to 2 to match the 2 partitions
    // in the orders.created topic for improved throughput.
    @Value("${kafka.concurrency.level:1}")
    private int concurrencyLevel;

    private static final Logger log =
            LoggerFactory.getLogger(KafkaConfig.class);

    @Bean
    public DefaultErrorHandler errorHandler(
            KafkaTemplate<String, Object> kafkaTemplate
    ) {


// Versao dlq
//        DeadLetterPublishingRecoverer recoverer =
//                new DeadLetterPublishingRecoverer(
//                        kafkaTemplate,
//                        (record, ex) ->
//                                new TopicPartition(
//                                        record.topic() + ".dlq",
//                                        record.partition()
//                                )
//                );


        // versao log de erro
        ConsumerRecordRecoverer recoverer =
                (record, ex) -> {

                    log.info(
                            """
                            Message failed after all retries.
                            topic={}
                            partition={}
                            offset={}
                            key={}
                            value={}
                            error={}
                            """,
                            record.topic(),
                            record.partition(),
                            record.offset(),
                            record.key(),
                            record.value(),
                            ex.getMessage(),
                            ex
                    );
                };

//        Caso quiser usar o retry com tempo fixo - a cada 2 seg
//        FixedBackOff fixedBackOff =
//                new FixedBackOff(2000L, 5);

        ExponentialBackOffWithMaxRetries backOff =
                new ExponentialBackOffWithMaxRetries(5);

        // start
        backOff.setInitialInterval(2000L);
        backOff.setMultiplier(2.0);
        // max sleep value
        backOff.setMaxInterval(3000L);

        return new DefaultErrorHandler(
                recoverer,
                backOff
        );
    }

    // Define o comportamento dos consumers.
    // deliveryAttemptHeader = retry em memória do DefaultErrorHandler
    // (não é o attempt do @RetryableTopic; esse está em retry_topic-attempts).
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
    kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            DefaultErrorHandler errorHandler
    ) {

        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory);

        factory.setCommonErrorHandler(errorHandler);

        // Configure concurrency level for parallel message processing
        // Each concurrent thread can process a different partition
        factory.setConcurrency(concurrencyLevel);

        factory.getContainerProperties()
                .setDeliveryAttemptHeader(true);

        return factory;
    }
}