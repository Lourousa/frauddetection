package org.jg.utils;

import static org.jg.utils.Utils.*;

import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TablePath;

public class FlussManagerRunner {

  private static final Logger logger = Logger.getLogger(String.valueOf(FlussManagerRunner.class));

  public static Connection getConnection(String bootstrapServer) {
    Configuration conf = FlussManager.getConfig(bootstrapServer);
    return FlussManager.getConn(conf);
  }

  public static void createTables(Connection conn) throws Exception {
    Admin admin = FlussManager.getAdmin(conn);
    FlussManager.dropDatabase(admin, FLUSS_DB_NAME);
    FlussManager.createDatabase(admin, FLUSS_DB_NAME, "Playing with Fluss");
    FlussManager.createTable(
        admin,
        FLUSS_DB_NAME,
        TRANSACTION_LOG,
        FlussManager.createTransactionDescriptor(FlussManager.createTransactionSchema()));
    FlussManager.createTable(
        admin,
        FLUSS_DB_NAME,
        ACCOUNT_TABLE,
        FlussManager.createAccountDescriptor(FlussManager.createAccountSchema()));
    FlussManager.createTable(
        admin,
        FLUSS_DB_NAME,
        FRAUD_TABLE,
        FlussManager.createFraudDescriptor(FlussManager.createFraudSchema()));
    logger.info("Tables created...");
  }

  public static void writeToTables(Connection conn) throws Exception {
    final AtomicLong GLOBAL_ID = new AtomicLong(1);
    final Random RANDOM = new Random();
    TablePath transactionPath = TablePath.of(FLUSS_DB_NAME, TRANSACTION_LOG);
    TablePath accountPath = TablePath.of(FLUSS_DB_NAME, ACCOUNT_TABLE);
    FlussManager.writeToTable(TableType.TABLE, accountPath, conn, FlussManager.getAccounts());
    for (int i = 0; i < 1000; i++) {

      boolean injectFraud = RANDOM.nextDouble() < 0.05;
      FlussManager.writeToTable(
          TableType.LOG,
          transactionPath,
          conn,
          FlussManager.getTransactions(GLOBAL_ID, RANDOM, injectFraud));
      logger.info("Records generated...");

      Thread.sleep(300);
    }
  }

  public static void main(String[] args) throws Exception {
    initFluss(FLUSS_BOOTSTRAP_SERVER_CLIENT);
  }

  public static void initFluss(String bootstrapServer) throws Exception {
    Connection conn = getConnection(bootstrapServer);
    //createTables(conn);
    writeToTables(conn);
  }
}
