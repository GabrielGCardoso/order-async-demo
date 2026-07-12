package com.example.order_async_demo.config;

public final class OrderTopics {

    public static final String CREATE = "order-create";
    public static final String DLQ = "order-dlq-create";

    /** Delays used by exponential backoff (initial 2000, max 3000). */
    public static final long RETRY_DELAY_INITIAL_MS = 2000L;
    public static final long RETRY_DELAY_MAX_MS = 3000L;

    private OrderTopics() {
    }

    public static String retry(long delayMs) {
        return "order-" + delayMs + "-retry-create";
    }
}
