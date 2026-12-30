package org.jg.agent;

import java.math.BigDecimal;

public record FraudHistoryEntry(
    long transactionId, long accountId, BigDecimal amount, long createdAt) {}
