package org.jg.agent;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

/** Only on-demand primary-key reads; statistics are already computed by Flink. */
@ApplicationScoped
public class FlussData {
  private static final Logger LOG = Logger.getLogger(InvestigationService.class);

  @Inject FlussConnection conn;

  @ConfigProperty(name = "fraud.fluss.database")
  String db;

  @ConfigProperty(name = "fraud.fluss.account-table")
  String accounts;

  @ConfigProperty(name = "fraud.fluss.fraud-table")
  String fraudTable;

  public String account(long accountId) throws Exception {
    LOG.infof("account tool called...");
    try (Table table = conn.get().getTable(TablePath.of(db, accounts))) {
      GenericRow key = new GenericRow(1);
      key.setField(0, accountId);
      var result = table.newLookup().createLookuper().lookup(key).get();
      if (result == null || result.getSingletonRow() == null) return "Account not found";
      return "accountId=" + accountId + ", name=" + result.getSingletonRow().getString(1);
    }
  }

  /** Prefix lookup on accountId: fraud PK (accountId, transactionId), bucket key accountId. */
  public List<FraudHistoryEntry> fraudHistory(long accountId, long excludeTransactionId)
      throws Exception {
    LOG.infof("fraudHistory tool called...");
    try (Table table = conn.get().getTable(TablePath.of(db, fraudTable))) {
      GenericRow key = new GenericRow(1);
      key.setField(0, accountId);
      var result = table.newLookup().lookupBy("accountId").createLookuper().lookup(key).get();
      List<FraudHistoryEntry> rows = new ArrayList<>();
      if (result == null) return rows;
      for (InternalRow row : result.getRowList()) {
        long tx = row.getLong(0);
        if (tx == excludeTransactionId) continue;
        rows.add(
            new FraudHistoryEntry(
                tx, row.getLong(1), row.getDecimal(3, 10, 2).toBigDecimal(), row.getLong(4)));
      }
      rows.sort(Comparator.comparingLong(FraudHistoryEntry::createdAt).reversed());
      return rows.size() > 10 ? new ArrayList<>(rows.subList(0, 10)) : rows;
    }
  }
}
