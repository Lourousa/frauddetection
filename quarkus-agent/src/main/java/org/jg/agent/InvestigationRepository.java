package org.jg.agent;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.types.DataTypes;
import org.eclipse.microprofile.config.inject.ConfigProperty;

@ApplicationScoped
public class InvestigationRepository {
  @Inject FlussConnection conn;

  @ConfigProperty(name = "fraud.fluss.database")
  String db;

  @ConfigProperty(name = "fraud.fluss.investigation-table")
  String tableName;

  public void initialize() throws Exception {
    var path = TablePath.of(db, tableName);
    Schema schema =
        Schema.newBuilder()
            .column("transactionId", DataTypes.BIGINT())
            .column("accountId", DataTypes.BIGINT())
            .column("investigatedAt", DataTypes.BIGINT())
            .column("riskLevel", DataTypes.STRING())
            .column("summary", DataTypes.STRING())
            .column("suspiciousPatterns", DataTypes.STRING())
            .column("recommendedAction", DataTypes.STRING())
            .column("evidence", DataTypes.STRING())
            .column("status", DataTypes.STRING())
            .primaryKey("transactionId")
            .build();
    var descriptor =
        TableDescriptor.builder().schema(schema).distributedBy(4, "transactionId").build();
    try (var admin = conn.get().getAdmin()) {
      admin.createTable(path, descriptor, true).get();
    }
  }

  public void save(InvestigationReport r) throws Exception {
    try (Table table = conn.get().getTable(TablePath.of(db, tableName))) {
      UpsertWriter writer = table.newUpsert().createWriter();
      GenericRow row = new GenericRow(9);
      row.setField(0, r.transactionId());
      row.setField(1, r.accountId());
      row.setField(2, r.investigatedAt());
      row.setField(3, s(r.riskLevel()));
      row.setField(4, s(r.summary()));
      row.setField(5, s(r.suspiciousPatterns()));
      row.setField(6, s(r.recommendedAction()));
      row.setField(7, s(r.evidence()));
      row.setField(8, s(r.status()));
      writer.upsert(row);
      writer.flush();
    }
  }

  private static BinaryString s(String v) {
    return BinaryString.fromString(v == null ? "" : v);
  }
}
