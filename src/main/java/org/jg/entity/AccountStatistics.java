package org.jg.entity;

import java.io.Serializable;
import java.math.BigDecimal;

public final class AccountStatistics implements Serializable {

  private static final long serialVersionUID = 1L;

  public long getTransactionCount() {
    return transactionCount;
  }

  public void setTransactionCount(long transactionCount) {
    this.transactionCount = transactionCount;
  }

  private long transactionCount;

  public BigDecimal getTotalAmount() {
    return totalAmount;
  }

  public void setTotalAmount(BigDecimal totalAmount) {
    this.totalAmount = totalAmount;
  }

  private BigDecimal totalAmount;

  public BigDecimal getAverageAmount() {
    return averageAmount;
  }

  public void setAverageAmount(BigDecimal averageAmount) {
    this.averageAmount = averageAmount;
  }

  private BigDecimal averageAmount;

  public BigDecimal getMaximumAmount() {
    return maximumAmount;
  }

  public void setMaximumAmount(BigDecimal maximumAmount) {
    this.maximumAmount = maximumAmount;
  }

  private BigDecimal maximumAmount;

  public AccountStatistics(
      long transactionCount,
      BigDecimal totalAmount,
      BigDecimal averageAmount,
      BigDecimal maximumAmount) {
    this.transactionCount = transactionCount;
    this.totalAmount = totalAmount;
    this.averageAmount = averageAmount;
    this.maximumAmount = maximumAmount;
  }

  public static AccountStatistics empty() {
    return new AccountStatistics(0, BigDecimal.ZERO, BigDecimal.ZERO, BigDecimal.ZERO);
  }
}
