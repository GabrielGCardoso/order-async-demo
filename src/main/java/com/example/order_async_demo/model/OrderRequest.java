package com.example.order_async_demo.model;

import java.math.BigDecimal;

public record OrderRequest(
        String orderId,
        String customerId,
        BigDecimal amount
) { }