package com.example.order_async_demo.config;

import org.springframework.kafka.retrytopic.DestinationTopic;
import org.springframework.kafka.retrytopic.RetryTopicNamesProviderFactory;
import org.springframework.kafka.retrytopic.SuffixingRetryTopicNamesProviderFactory.SuffixingRetryTopicNamesProvider;

/**
 * Maps retry/DLT destinations to explicit topic names:
 * order-create → order-{delay}-retry-create → order-dlq-create
 */
public class OrderRetryTopicNamesProviderFactory implements RetryTopicNamesProviderFactory {

    @Override
    public RetryTopicNamesProvider createRetryTopicNamesProvider(
            DestinationTopic.Properties properties
    ) {
        return new SuffixingRetryTopicNamesProvider(properties) {
            @Override
            public String getTopicName(String topic) {
                if (properties.isMainEndpoint()) {
                    return topic;
                }
                if (properties.isDltTopic()) {
                    return OrderTopics.DLQ;
                }
                return OrderTopics.retry(properties.delay());
            }
        };
    }
}
