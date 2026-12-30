package org.jg.serde;

import org.apache.flink.types.RowKind;
import org.apache.fluss.flink.row.OperationType;
import org.apache.fluss.flink.row.RowWithOp;
import org.apache.fluss.flink.sink.serializer.FlussSerializationSchema;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.GenericRow;
import org.jg.entity.EnrichedFraud;

public class EnrichedFraudSerializationSchema implements FlussSerializationSchema<EnrichedFraud> {

  private static final long serialVersionUID = 1L;

  @Override
  public void open(InitializationContext context) throws Exception {}

  @Override
  public RowWithOp serialize(EnrichedFraud value) throws Exception {
    GenericRow row = new GenericRow(12);

    row.setField(0, value.getTransactionId());
    row.setField(1, value.getAccountId());
    row.setField(2, BinaryString.fromString(value.getName()));

    row.setField(3, Decimal.fromBigDecimal(value.getAmount(), 18, 2));
    row.setField(4, value.getCreatedAt());

    row.setField(5, value.getPreviousTransactionCount1h());
    row.setField(6, Decimal.fromBigDecimal(value.getPreviousAverageAmount1h(), 18, 2));
    row.setField(7, Decimal.fromBigDecimal(value.getPreviousMaximumAmount1h(), 18, 2));

    row.setField(8, value.getCurrentTransactionCount1h());
    row.setField(9, Decimal.fromBigDecimal(value.getCurrentTotalAmount1h(), 18, 2));
    row.setField(10, Decimal.fromBigDecimal(value.getCurrentAverageAmount1h(), 18, 2));
    row.setField(11, Decimal.fromBigDecimal(value.getCurrentMaximumAmount1h(), 18, 2));

    RowKind rowKind = value.getKind();
    switch (rowKind) {
      case INSERT:
        return new RowWithOp(row, OperationType.UPSERT);
      default:
        throw new IllegalArgumentException("Unsupported row kind: " + rowKind);
    }
  }
}
