package org.jg.utils;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import org.apache.flink.types.RowKind;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.row.RowWithOp;
import org.apache.fluss.metadata.*;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataTypes;
import org.jg.entity.Account;
import org.jg.entity.EnrichedFraud;
import org.jg.entity.Transaction;
import org.jg.serde.AccountSerializationSchema;
import org.jg.serde.TransactionSerializationSchema;

public class FlussManager {

  public static Configuration getConfig(String boostrapServer) {
    Configuration conf = new Configuration();
    conf.setString("bootstrap.servers", boostrapServer);
    return conf;
  }

  public static Connection getConn(Configuration conf) {
    return ConnectionFactory.createConnection(conf);
  }

  public static Admin getAdmin(Connection conn) {
    return conn.getAdmin();
  }

  public static void dropDatabase(Admin admin, String db)
      throws ExecutionException, InterruptedException {
    admin.dropDatabase(db, true, true).get();
  }

  public static void createDatabase(Admin admin, String db, String comment)
      throws ExecutionException, InterruptedException {
    DatabaseDescriptor descriptor =
        DatabaseDescriptor.builder().comment(comment).customProperty("owner", "jg").build();
    admin.createDatabase(db, descriptor, true).get();
  }

  public static Schema createTransactionSchema() {
    return Schema.newBuilder()
        .column(Transaction.ID, DataTypes.BIGINT())
        .column(Transaction.ACCOUNT_ID, DataTypes.BIGINT())
        .column(Transaction.CREATED_AT, DataTypes.BIGINT())
        .column(Transaction.AMOUNT, DataTypes.DECIMAL(10, 2))
        .build();
  }

  public static TableDescriptor createTransactionDescriptor(Schema schema) {
    return TableDescriptor.builder()
        .schema(schema)
        .distributedBy(4, Transaction.ACCOUNT_ID) // few buckets for local testing
        .build();
  }

  public static Schema createAccountSchema() {
    return Schema.newBuilder()
        .column(Account.ID, DataTypes.BIGINT())
        .column(Account.NAME, DataTypes.STRING())
        .column(Account.UPDATED_AT, DataTypes.BIGINT())
        .primaryKey(Account.ID)
        .build();
  }

  public static TableDescriptor createAccountDescriptor(Schema schema) {
    return TableDescriptor.builder().schema(schema).distributedBy(4, Account.ID).build();
  }

  public static Schema createFraudSchema() {
    return Schema.newBuilder()
        .column(EnrichedFraud.TRANSACTION_ID, DataTypes.BIGINT())
        .column(EnrichedFraud.ACCOUNT_ID, DataTypes.BIGINT())
        .column(EnrichedFraud.NAME, DataTypes.STRING())
        .column(EnrichedFraud.AMOUNT, DataTypes.DECIMAL(10, 2))
        .column(EnrichedFraud.CREATED_AT, DataTypes.BIGINT())
        // Previous 1-hour statistics (excluding current transaction)
        .column(EnrichedFraud.PREVIOUS_TRANSACTION_COUNT_1H, DataTypes.BIGINT())
        .column(EnrichedFraud.PREVIOUS_AVERAGE_AMOUNT_1H, DataTypes.DECIMAL(18, 2))
        .column(EnrichedFraud.PREVIOUS_MAXIMUM_AMOUNT_1H, DataTypes.DECIMAL(18, 2))
        // Current 1-hour statistics (including current transaction)
        .column(EnrichedFraud.CURRENT_TRANSACTION_COUNT_1H, DataTypes.BIGINT())
        .column(EnrichedFraud.CURRENT_TOTAL_AMOUNT_1H, DataTypes.DECIMAL(18, 2))
        .column(EnrichedFraud.CURRENT_AVERAGE_AMOUNT_1H, DataTypes.DECIMAL(18, 2))
        .column(EnrichedFraud.CURRENT_MAXIMUM_AMOUNT_1H, DataTypes.DECIMAL(18, 2))
        .primaryKey(EnrichedFraud.ACCOUNT_ID, EnrichedFraud.TRANSACTION_ID)
        .build();
  }

  public static TableDescriptor createFraudDescriptor(Schema schema) {
    return TableDescriptor.builder()
        .schema(schema)
        .distributedBy(4, EnrichedFraud.ACCOUNT_ID)
        .property("table.datalake.enabled", "false")
        .property("table.datalake.freshness", "30s")
        .property("table.datalake.auto-compaction", "true")
        .customProperty("bucket.key", "accountId")
        .build();
  }

  public static void createTable(
      Admin admin, String db, String table, TableDescriptor tableDescriptor)
      throws ExecutionException, InterruptedException {
    TablePath tablePath = TablePath.of(db, table);
    admin.createTable(tablePath, tableDescriptor, false).get();
    TableInfo tableInfo = admin.getTableInfo(tablePath).get();
    System.out.println(tableInfo);
  }

  public static void writeToTable(
      Enum<Utils.TableType> tableType,
      TablePath tablePath,
      Connection connection,
      List<InternalRow> rows) {
    Table table = connection.getTable(tablePath);
    if (tableType.equals(Utils.TableType.LOG)) {
      AppendWriter writer = table.newAppend().createWriter();
      rows.forEach(writer::append);
      writer.flush();
    } else {
      UpsertWriter writer = table.newUpsert().createWriter();
      rows.forEach(writer::upsert);
      writer.flush();
    }
  }

  private static long generateRandomAccountId(Random RANDOM) {
    return 1L + (Math.abs(RANDOM.nextLong()) % 9_999_999_000L);
  }

  private static final long[] ACCOUNT_IDS = {1006L, 1007L, 1008L, 1009L};

  private static final Map<Long, Integer> ACCOUNT_AVERAGES =
      Map.of(
          1006L, 45,
          1007L, 350,
          1008L, 120,
          1009L, 700);

  private static final BigDecimal SMALL_AMOUNT = new BigDecimal("0.80");

  public static List<InternalRow> getTransactions(
      AtomicLong globalId, Random random, boolean injectFraud) throws Exception {

    List<Transaction> transactions = new ArrayList<>();

    // Generate normal transactions.
    for (int i = 0; i < 8; i++) {

      long accountId = ACCOUNT_IDS[random.nextInt(ACCOUNT_IDS.length)];

      int average = ACCOUNT_AVERAGES.get(accountId);

      // Generate an amount between 50% and 150% of the average.
      double multiplier = 0.5 + random.nextDouble();

      BigDecimal amount =
          BigDecimal.valueOf(average * multiplier).setScale(2, RoundingMode.HALF_UP);

      long eventTime = System.currentTimeMillis() - random.nextInt(1000);

      transactions.add(
          new Transaction(
              globalId.getAndIncrement(), accountId, eventTime, amount, RowKind.INSERT));
    }

    // Occasionally generate a suspicious transaction sequence.
    if (injectFraud) {

      long fraudAccountId = ACCOUNT_IDS[random.nextInt(ACCOUNT_IDS.length)];

      long eventTime = System.currentTimeMillis() - random.nextInt(1000);

      // Small transaction, simulating card testing.
      transactions.add(
          new Transaction(
              globalId.getAndIncrement(), fraudAccountId, eventTime, SMALL_AMOUNT, RowKind.INSERT));

      // Large transaction immediately afterwards.
      BigDecimal fraudAmount =
          random.nextBoolean() ? new BigDecimal("1500.00") : new BigDecimal("550.00");

      transactions.add(
          new Transaction(
              globalId.getAndIncrement(), fraudAccountId, eventTime, fraudAmount, RowKind.INSERT));
    }

    TransactionSerializationSchema schema = new TransactionSerializationSchema();

    schema.open(null);

    return transactions.stream()
        .map(
            tx -> {
              try {
                RowWithOp rowWithOp = schema.serialize(tx);
                return rowWithOp.getRow();
              } catch (Exception e) {
                throw new RuntimeException("Serialization failed for transaction: " + tx, e);
              }
            })
        .collect(Collectors.toList());
  }

  public static List<InternalRow> getAccounts() throws Exception {
    List<Account> accounts =
        List.of(
            new Account(1006L, "account1006", System.currentTimeMillis(), RowKind.INSERT),
            new Account(1007L, "account1007", System.currentTimeMillis(), RowKind.INSERT),
            new Account(1008L, "account1008", System.currentTimeMillis(), RowKind.INSERT),
            new Account(1009L, "account1009", System.currentTimeMillis(), RowKind.INSERT));
    AccountSerializationSchema schema = new AccountSerializationSchema();
    schema.open(null);
    return accounts.stream()
        .map(
            account -> {
              try {
                RowWithOp rowWithOp = schema.serialize(account);
                return rowWithOp.getRow();
              } catch (Exception e) {
                throw new RuntimeException("Serialization failed for account: " + account, e);
              }
            })
        .collect(Collectors.toList());
  }
}
