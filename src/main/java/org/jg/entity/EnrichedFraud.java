package org.jg.entity;

import java.io.Serializable;
import java.math.BigDecimal;

import org.apache.flink.types.RowKind;

public final class EnrichedFraud implements Serializable {

  private static final long serialVersionUID = 1L;

  public static final String TRANSACTION_ID = "transactionId";
  public static final String ACCOUNT_ID = "accountId";
  public static final String NAME = "name";
  public static final String AMOUNT = "amount";
  public static final String CREATED_AT = "createdAt";

  public static final String PREVIOUS_TRANSACTION_COUNT_1H = "previousTransactionCount1h";
  public static final String PREVIOUS_AVERAGE_AMOUNT_1H = "previousAverageAmount1h";
  public static final String PREVIOUS_MAXIMUM_AMOUNT_1H = "previousMaximumAmount1h";

  public static final String CURRENT_TRANSACTION_COUNT_1H = "currentTransactionCount1h";
  public static final String CURRENT_TOTAL_AMOUNT_1H = "currentTotalAmount1h";
  public static final String CURRENT_AVERAGE_AMOUNT_1H = "currentAverageAmount1h";
  public static final String CURRENT_MAXIMUM_AMOUNT_1H = "currentMaximumAmount1h";

  private long transactionId;
  private long accountId;
  private String name;
  private BigDecimal amount;
  private long createdAt;

  private long previousTransactionCount1h;
  private BigDecimal previousAverageAmount1h;
  private BigDecimal previousMaximumAmount1h;

  private long currentTransactionCount1h;
  private BigDecimal currentTotalAmount1h;
  private BigDecimal currentAverageAmount1h;
  private BigDecimal currentMaximumAmount1h;

  private RowKind kind;

  public EnrichedFraud() {}

  public EnrichedFraud(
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
      BigDecimal currentMaximumAmount1h,
      RowKind kind) {

    this.transactionId = transactionId;
    this.accountId = accountId;
    this.name = name;
    this.amount = amount;
    this.createdAt = createdAt;
    this.previousTransactionCount1h = previousTransactionCount1h;
    this.previousAverageAmount1h = previousAverageAmount1h;
    this.previousMaximumAmount1h = previousMaximumAmount1h;
    this.currentTransactionCount1h = currentTransactionCount1h;
    this.currentTotalAmount1h = currentTotalAmount1h;
    this.currentAverageAmount1h = currentAverageAmount1h;
    this.currentMaximumAmount1h = currentMaximumAmount1h;
    this.kind = kind;
  }

  public long getTransactionId() {
    return transactionId;
  }

  public void setTransactionId(long transactionId) {
    this.transactionId = transactionId;
  }

  public long getAccountId() {
    return accountId;
  }

  public void setAccountId(long accountId) {
    this.accountId = accountId;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public BigDecimal getAmount() {
    return amount;
  }

  public void setAmount(BigDecimal amount) {
    this.amount = amount;
  }

  public long getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(long createdAt) {
    this.createdAt = createdAt;
  }

  public long getPreviousTransactionCount1h() {
    return previousTransactionCount1h;
  }

  public void setPreviousTransactionCount1h(long previousTransactionCount1h) {
    this.previousTransactionCount1h = previousTransactionCount1h;
  }

  public BigDecimal getPreviousAverageAmount1h() {
    return previousAverageAmount1h;
  }

  public void setPreviousAverageAmount1h(BigDecimal previousAverageAmount1h) {
    this.previousAverageAmount1h = previousAverageAmount1h;
  }

  public BigDecimal getPreviousMaximumAmount1h() {
    return previousMaximumAmount1h;
  }

  public void setPreviousMaximumAmount1h(BigDecimal previousMaximumAmount1h) {
    this.previousMaximumAmount1h = previousMaximumAmount1h;
  }

  public long getCurrentTransactionCount1h() {
    return currentTransactionCount1h;
  }

  public void setCurrentTransactionCount1h(long currentTransactionCount1h) {
    this.currentTransactionCount1h = currentTransactionCount1h;
  }

  public BigDecimal getCurrentTotalAmount1h() {
    return currentTotalAmount1h;
  }

  public void setCurrentTotalAmount1h(BigDecimal currentTotalAmount1h) {
    this.currentTotalAmount1h = currentTotalAmount1h;
  }

  public BigDecimal getCurrentAverageAmount1h() {
    return currentAverageAmount1h;
  }

  public void setCurrentAverageAmount1h(BigDecimal currentAverageAmount1h) {
    this.currentAverageAmount1h = currentAverageAmount1h;
  }

  public BigDecimal getCurrentMaximumAmount1h() {
    return currentMaximumAmount1h;
  }

  public void setCurrentMaximumAmount1h(BigDecimal currentMaximumAmount1h) {
    this.currentMaximumAmount1h = currentMaximumAmount1h;
  }

  public RowKind getKind() {
    return kind;
  }

  public void setKind(RowKind kind) {
    this.kind = kind;
  }

  @Override
  public String toString() {
    return String.format(
        "EnrichedFraud{"
            + "transactionId=%s, accountId=%s, name='%s', amount=%s, createdAt=%s, "
            + "previousTransactionCount1h=%s, previousAverageAmount1h=%s, "
            + "previousMaximumAmount1h=%s, currentTransactionCount1h=%s, "
            + "currentTotalAmount1h=%s, currentAverageAmount1h=%s, "
            + "currentMaximumAmount1h=%s, kind=%s"
            + "}",
        transactionId,
        accountId,
        name,
        amount,
        createdAt,
        previousTransactionCount1h,
        previousAverageAmount1h,
        previousMaximumAmount1h,
        currentTransactionCount1h,
        currentTotalAmount1h,
        currentAverageAmount1h,
        currentMaximumAmount1h,
        kind);
  }
}
