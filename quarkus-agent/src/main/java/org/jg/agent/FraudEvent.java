package org.jg.agent;

import java.math.BigDecimal;

/** Exact column order of the Fluss enriched fraud log. */
public record FraudEvent(
    long transactionId,
    long accountId,
    String name,
    BigDecimal amount,
    long createdAt,
    long previousTransactionCount1h,
    BigDecimal previousAverageAmount1h,
    BigDecimal previousMaximumAmount1h,
    long currentTransactionCount1h,
    BigDecimal currentTotalAmount1h,
    BigDecimal currentAverageAmount1h,
    BigDecimal currentMaximumAmount1h) {}
