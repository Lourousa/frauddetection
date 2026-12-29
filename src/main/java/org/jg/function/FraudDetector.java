package org.jg.function;

import java.math.BigDecimal;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.jg.entity.Fraud;
import org.jg.entity.TransactionWithStatistics;

public class FraudDetector extends KeyedProcessFunction<Long, TransactionWithStatistics, Fraud> {

  private static final long serialVersionUID = 1L;

  private static final BigDecimal SMALL_AMOUNT = BigDecimal.valueOf(1.00);
  private static final BigDecimal LARGE_AMOUNT = BigDecimal.valueOf(500.00);
  private static final long ONE_MINUTE = 60 * 1000;

  private transient ValueState<Boolean> flagState;
  private transient ValueState<Long> timerState;

  @Override
  public void open(OpenContext openContext) {
    ValueStateDescriptor<Boolean> flagDescriptor =
        new ValueStateDescriptor<>("flag", Types.BOOLEAN);
    flagState = getRuntimeContext().getState(flagDescriptor);
    ValueStateDescriptor<Long> timerDescriptor =
        new ValueStateDescriptor<>("timer-state", Types.LONG);
    timerState = getRuntimeContext().getState(timerDescriptor);
  }

  @Override
  public void processElement(
      TransactionWithStatistics transaction, Context context, Collector<Fraud> collector)
      throws Exception {

    Boolean lastTransactionWasSmall = flagState.value();

    if (lastTransactionWasSmall != null) {

      if (transaction.transaction().getAmount().compareTo(LARGE_AMOUNT) > 0) {

        Fraud fraud = new Fraud();

        // Original transaction
        fraud.setTransactionId(transaction.transaction().getId());
        fraud.setAccountId(transaction.transaction().getAccountId());
        fraud.setAmount(transaction.transaction().getAmount());
        fraud.setCreatedAt(transaction.transaction().getCreatedAt());

        // Previous 1-hour statistics
        fraud.setPreviousTransactionCount1h(transaction.previousStatistics().getTransactionCount());

        fraud.setPreviousAverageAmount1h(transaction.previousStatistics().getAverageAmount());

        fraud.setPreviousMaximumAmount1h(transaction.previousStatistics().getMaximumAmount());

        // Current 1-hour statistics
        fraud.setCurrentTransactionCount1h(transaction.currentStatistics().getTransactionCount());

        fraud.setCurrentTotalAmount1h(transaction.currentStatistics().getTotalAmount());

        fraud.setCurrentAverageAmount1h(transaction.currentStatistics().getAverageAmount());

        fraud.setCurrentMaximumAmount1h(transaction.currentStatistics().getMaximumAmount());

        collector.collect(fraud);
      }

      cleanUp(context);
    }

    if (transaction.transaction().getAmount().compareTo(SMALL_AMOUNT) < 0) {
      flagState.update(true);

      long timer = context.timerService().currentProcessingTime() + ONE_MINUTE;

      context.timerService().registerProcessingTimeTimer(timer);
      timerState.update(timer);
    }
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext ctx, Collector<Fraud> out) {
    timerState.clear();
    flagState.clear();
  }

  private void cleanUp(Context ctx) throws Exception {
    Long timer = timerState.value();
    ctx.timerService().deleteProcessingTimeTimer(timer);
    timerState.clear();
    flagState.clear();
  }
}
