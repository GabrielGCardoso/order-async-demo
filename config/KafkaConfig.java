package com.example.order_async_demo.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Map;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    private static final Logger log =
            LoggerFactory.getLogger(KafkaConfig.class);

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        return new DefaultKafkaProducerFactory<>(Map.of());
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(
            ProducerFactory<String, Object> producerFactory
    ) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(Map.of());
    }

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

    // Define o comportamento dos consumers
    // aqui sendo usado para colocar o header dos attempts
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

        factory.getContainerProperties()
                .setDeliveryAttemptHeader(true);

        return factory;
    }
}