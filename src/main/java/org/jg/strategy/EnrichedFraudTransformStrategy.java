package org.jg.strategy;

import static org.jg.entity.EnrichedFraud.*;

import java.math.BigDecimal;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.types.RowKind;
import org.jg.entity.EnrichedFraud;
import org.jg.entity.Fraud;
import org.jg.utils.FlinkEnv;

public class EnrichedFraudTransformStrategy implements TransformStrategy<Fraud, EnrichedFraud> {

  private final FlinkEnv env;

  public EnrichedFraudTransformStrategy(FlinkEnv env) {
    this.env = env;
  }

  public DataStream<EnrichedFraud> transform(DataStream<Fraud> fraudsDs) {
    Table fraudsTb =
        env.getTableEnv()
            .fromDataStream(
                fraudsDs,
                Schema.newBuilder()
                    .column(TRANSACTION_ID, DataTypes.BIGINT())
                    .column(ACCOUNT_ID, DataTypes.BIGINT())
                    .column(AMOUNT, DataTypes.DECIMAL(10, 2))
                    .column(CREATED_AT, DataTypes.BIGINT())
                    .column(PREVIOUS_TRANSACTION_COUNT_1H, DataTypes.BIGINT())
                    .column(PREVIOUS_AVERAGE_AMOUNT_1H, DataTypes.DECIMAL(18, 2))
                    .column(PREVIOUS_MAXIMUM_AMOUNT_1H, DataTypes.DECIMAL(18, 2))
                    .column(CURRENT_TRANSACTION_COUNT_1H, DataTypes.BIGINT())
                    .column(CURRENT_TOTAL_AMOUNT_1H, DataTypes.DECIMAL(18, 2))
                    .column(CURRENT_AVERAGE_AMOUNT_1H, DataTypes.DECIMAL(18, 2))
                    .column(CURRENT_MAXIMUM_AMOUNT_1H, DataTypes.DECIMAL(18, 2))
                    .columnByExpression("procTime", "PROCTIME()")
                    .build());

    env.getTableEnv().createTemporaryView("fraudsView", fraudsTb);

    Table enrichedFraudTb =
        env.getTableEnv()
            .sqlQuery(
                "SELECT\n"
                    + " f.transactionId,\n"
                    + " f.accountId,\n"
                    + " a.name,\n"
                    + " f.amount,\n"
                    + " f.createdAt,\n"
                    + " f.previousTransactionCount1h,\n"
                    + " f.previousAverageAmount1h,\n"
                    + " f.previousMaximumAmount1h,\n"
                    + " f.currentTransactionCount1h,\n"
                    + " f.currentTotalAmount1h,\n"
                    + " f.currentAverageAmount1h,\n"
                    + " f.currentMaximumAmount1h\n"
                    + "FROM fraudsView AS f\n"
                    + "LEFT JOIN account FOR SYSTEM_TIME AS OF f.procTime AS a\n"
                    + "ON f.accountId = a.id");

    return env.getTableEnv()
        .toDataStream(enrichedFraudTb)
        .map(
            row ->
                new EnrichedFraud(
                    (long) row.getField(TRANSACTION_ID),
                    (long) row.getField(ACCOUNT_ID),
                    (String) row.getField(NAME),
                    (BigDecimal) row.getField(AMOUNT),
                    (long) row.getField(CREATED_AT),
                    (long) row.getField(PREVIOUS_TRANSACTION_COUNT_1H),
                    (BigDecimal) row.getField(PREVIOUS_AVERAGE_AMOUNT_1H),
                    (BigDecimal) row.getField(PREVIOUS_MAXIMUM_AMOUNT_1H),
                    (long) row.getField(CURRENT_TRANSACTION_COUNT_1H),
                    (BigDecimal) row.getField(CURRENT_TOTAL_AMOUNT_1H),
                    (BigDecimal) row.getField(CURRENT_AVERAGE_AMOUNT_1H),
                    (BigDecimal) row.getField(CURRENT_MAXIMUM_AMOUNT_1H),
                    RowKind.INSERT));
  }
}
