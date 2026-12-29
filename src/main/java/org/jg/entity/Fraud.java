package org.jg.entity;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Objects;

public final class Fraud implements Serializable {

  private static final long serialVersionUID = 1L;

  private long transactionId;
  private long accountId;
  private BigDecimal amount;
  private long createdAt;

  private long previousTransactionCount1h;
  private BigDecimal previousAverageAmount1h;
  private BigDecimal previousMaximumAmount1h;

  private long currentTransactionCount1h;
  private BigDecimal currentTotalAmount1h;
  private BigDecimal currentAverageAmount1h;
  private BigDecimal currentMaximumAmount1h;

  public Fraud() {}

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

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    Fraud fraud = (Fraud) o;
    return transactionId == fraud.transactionId && accountId == fraud.accountId;
  }

  @Override
  public int hashCode() {
    return Objects.hash(transactionId, accountId);
  }

  @Override
  public String toString() {
    return String.format(
        "Fraud{transactionId=%s, accountId=%s, amount=%s, createdAt=%s, "
            + "previousTransactionCount1h=%s, previousAverageAmount1h=%s, "
            + "previousMaximumAmount1h=%s, currentTransactionCount1h=%s, "
            + "currentTotalAmount1h=%s, currentAverageAmount1h=%s, "
            + "currentMaximumAmount1h=%s}",
        transactionId,
        accountId,
        amount,
        createdAt,
        previousTransactionCount1h,
        previousAverageAmount1h,
        previousMaximumAmount1h,
        currentTransactionCount1h,
        currentTotalAmount1h,
        currentAverageAmount1h,
        currentMaximumAmount1h);
  }
}
