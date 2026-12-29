package org.jg.entity;

import java.io.Serializable;

public final class TransactionWithStatistics implements Serializable {

  private static final long serialVersionUID = 1L;

  private final Transaction transaction;
  private final AccountStatistics previousStatistics;
  private final AccountStatistics currentStatistics;

  public TransactionWithStatistics(
      Transaction transaction,
      AccountStatistics previousStatistics,
      AccountStatistics currentStatistics) {
    this.transaction = transaction;
    this.previousStatistics = previousStatistics;
    this.currentStatistics = currentStatistics;
  }

  public Transaction transaction() {
    return transaction;
  }

  public AccountStatistics previousStatistics() {
    return previousStatistics;
  }

  public AccountStatistics currentStatistics() {
    return currentStatistics;
  }
}
