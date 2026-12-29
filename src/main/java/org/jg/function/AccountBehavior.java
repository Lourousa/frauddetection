package org.jg.function;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.jg.entity.AccountStatistics;
import org.jg.entity.Transaction;
import org.jg.entity.TransactionWithStatistics;

public class AccountBehavior
    extends KeyedProcessFunction<Long, Transaction, TransactionWithStatistics> {

  private static final long WINDOW_MS = Duration.ofHours(1).toMillis();

  public static final OutputTag<Transaction> LATE_TRANSACTIONS =
      new OutputTag<Transaction>("late-transactions") {};

  private transient MapState<Long, Transaction> transactions;

  private transient MapState<Long, List<Long>> expirationIndex;

  @Override
  public void open(Configuration parameters) {

    MapStateDescriptor<Long, Transaction> transactionsDescriptor =
        new MapStateDescriptor<>(
            "account-transactions-1h", Types.LONG, Types.POJO(Transaction.class));

    transactions = getRuntimeContext().getMapState(transactionsDescriptor);

    MapStateDescriptor<Long, List<Long>> expirationDescriptor =
        new MapStateDescriptor<>(
            "account-transactions-expiration-index", Types.LONG, Types.LIST(Types.LONG));

    expirationIndex = getRuntimeContext().getMapState(expirationDescriptor);
  }

  @Override
  public void processElement(
      Transaction transaction, Context ctx, Collector<TransactionWithStatistics> out)
      throws Exception {

    long timestamp = transaction.getCreatedAt();
    long watermark = ctx.timerService().currentWatermark();

    if (timestamp <= watermark) {
      ctx.output(LATE_TRANSACTIONS, transaction);
      return;
    }

    long windowStart = timestamp - WINDOW_MS;

    // Avoid processing the same transaction twice.
    if (transactions.contains(transaction.getId())) {
      return;
    }

    // Statistics excluding the current transaction.
    AccountStatistics previousStatistics = calculateStatistics(windowStart, timestamp);

    // Add the current transaction.
    transactions.put(transaction.getId(), transaction);

    long expirationTimestamp = timestamp + WINDOW_MS + 1;

    List<Long> transactionIds = expirationIndex.get(expirationTimestamp);

    if (transactionIds == null) {
      transactionIds = new ArrayList<>();
    } else {
      transactionIds = new ArrayList<>(transactionIds);
    }

    transactionIds.add(transaction.getId());

    expirationIndex.put(expirationTimestamp, transactionIds);

    // Schedule state cleanup.
    ctx.timerService().registerEventTimeTimer(expirationTimestamp);

    // Statistics including the current transaction.
    AccountStatistics currentStatistics =
        calculateCurrentStatistics(previousStatistics, transaction);

    out.collect(new TransactionWithStatistics(transaction, previousStatistics, currentStatistics));
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext ctx, Collector<TransactionWithStatistics> out)
      throws Exception {

    List<Long> transactionIds = expirationIndex.get(timestamp);

    if (transactionIds == null) {
      return;
    }

    for (Long transactionId : transactionIds) {
      transactions.remove(transactionId);
    }

    expirationIndex.remove(timestamp);
  }

  private AccountStatistics calculateCurrentStatistics(
      AccountStatistics previousStatistics, Transaction transaction) {
    return new AccountStatistics(
        previousStatistics.getTransactionCount() + 1,
        previousStatistics.getTotalAmount().add(transaction.getAmount()),
        previousStatistics
            .getTotalAmount()
            .add(transaction.getAmount())
            .divide(
                BigDecimal.valueOf(previousStatistics.getTransactionCount() + 1),
                2,
                RoundingMode.HALF_UP),
        previousStatistics.getMaximumAmount().max(transaction.getAmount()));
  }

  private AccountStatistics calculateStatistics(long windowStart, long currentTimestamp)
      throws Exception {

    long count = 0;

    BigDecimal total = BigDecimal.ZERO;
    BigDecimal maximum = BigDecimal.ZERO;

    for (Transaction transaction : transactions.values()) {

      long timestamp = transaction.getCreatedAt();

      if (timestamp < windowStart || timestamp > currentTimestamp) {
        continue;
      }

      BigDecimal amount = transaction.getAmount();

      count++;
      total = total.add(amount);

      if (amount.compareTo(maximum) > 0) {
        maximum = amount;
      }
    }

    if (count == 0) {
      return AccountStatistics.empty();
    }

    BigDecimal average = total.divide(BigDecimal.valueOf(count), 2, RoundingMode.HALF_UP);

    return new AccountStatistics(count, total, average, maximum);
  }
}
