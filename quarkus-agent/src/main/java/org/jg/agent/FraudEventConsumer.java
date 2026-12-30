package org.jg.agent;

import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

/**
 * Sequential fraud-event consumer. Checkpoints contain the NEXT offset to read, not the last
 * processed offset. Run only one instance per checkpoint file; this is not a consumer group.
 */
@ApplicationScoped
public class FraudEventConsumer {
  private static final Logger LOG = Logger.getLogger(FraudEventConsumer.class);

  @Inject FlussConnection connection;
  @Inject InvestigationService investigations;

  @ConfigProperty(name = "fraud.fluss.database")
  String database;

  @ConfigProperty(name = "fraud.fluss.fraud-table")
  String fraudTable;

  @ConfigProperty(name = "fraud.consumer.enabled", defaultValue = "true")
  boolean enabled;

  @ConfigProperty(name = "fraud.consumer.start-position", defaultValue = "earliest")
  String startPosition;

  @ConfigProperty(
      name = "fraud.consumer.checkpoint-file",
      defaultValue = "./data/fraud-consumer.properties")
  String checkpointFile;

  @ConfigProperty(name = "fraud.consumer.retry-delay-ms", defaultValue = "2000")
  long retryDelayMs;

  private volatile boolean running;
  private ExecutorService worker;

  void start(@Observes StartupEvent ignored) {
    if (!enabled) return;
    running = true;
    worker =
        Executors.newSingleThreadExecutor(
            r -> {
              Thread t = new Thread(r, "fluss-fraud-consumer");
              t.setDaemon(false);
              return t;
            });
    worker.submit(this::consume);
  }

  private void consume() {
    while (running) {
      try {
        consumeUntilFailure();
      } catch (Exception e) {
        if (running) LOG.error("Fraud consumer failed; restarting from committed offsets", e);
      }
      if (running) {
        try {
          Thread.sleep(Math.max(100, retryDelayMs));
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  private void consumeUntilFailure() throws Exception {
    TablePath path = TablePath.of(database, fraudTable);
    Map<Integer, Long> nextOffsets = readCheckpoints();
    try (Table table = connection.get().getTable(path);
        LogScanner scanner = table.newScan().createLogScanner()) {
      int buckets = table.getTableInfo().getNumBuckets();
      for (int bucket = 0; bucket < buckets; bucket++) {
        Long offset = nextOffsets.get(bucket);
        if (offset != null) scanner.subscribe(bucket, offset);
        else if ("earliest".equalsIgnoreCase(startPosition)) scanner.subscribeFromBeginning(bucket);
        else if ("latest".equalsIgnoreCase(startPosition))
          throw new IllegalArgumentException(
              "latest requires explicit offsets; use earliest or a checkpoint");
        else throw new IllegalArgumentException("Invalid start position: " + startPosition);
      }
      while (running && !Thread.currentThread().isInterrupted()) {
        ScanRecords batch = scanner.poll(Duration.ofSeconds(1));
        for (TableBucket bucket : batch.buckets()) {
          int bucketId = bucket.getBucket();
          for (ScanRecord record : batch.records(bucket)) {
            if (!running) return;
            // PK changelog may contain UPDATE_BEFORE and DELETE; these are not new alerts.
            String change = String.valueOf(record.getChangeType()).toUpperCase();
            boolean actionable =
                change.equals("INSERT")
                    || change.equals("UPDATE_AFTER")
                    || change.equals("+I")
                    || change.equals("+U");
            if (actionable) {
              FraudEvent event = decode(record.getRow());
              // Only checkpoint after investigation has been persisted.
              investigations.investigate(event);
            }
            long next = record.logOffset() + 1;
            nextOffsets.put(bucketId, next);
            writeCheckpoints(nextOffsets);
            LOG.debugf("Processed fraud changelog bucket %d, next offset %d", bucketId, next);
          }
        }
      }
    }
  }

  /** Fluss columns in the exact order defined by createFraudSchema(). */
  static FraudEvent decode(InternalRow row) {
    return new FraudEvent(
        row.getLong(0),
        row.getLong(1),
        row.isNullAt(2) ? null : row.getString(2).toString(),
        row.getDecimal(3, 10, 2).toBigDecimal(),
        row.getLong(4),
        row.getLong(5),
        row.getDecimal(6, 18, 2).toBigDecimal(),
        row.getDecimal(7, 18, 2).toBigDecimal(),
        row.getLong(8),
        row.getDecimal(9, 18, 2).toBigDecimal(),
        row.getDecimal(10, 18, 2).toBigDecimal(),
        row.getDecimal(11, 18, 2).toBigDecimal());
  }

  private Map<Integer, Long> readCheckpoints() throws IOException {
    Map<Integer, Long> result = new HashMap<>();
    Path file = Path.of(checkpointFile);
    if (!Files.exists(file)) return result;
    Properties properties = new Properties();
    try (var in = Files.newInputStream(file)) {
      properties.load(in);
    }
    for (String key : properties.stringPropertyNames()) {
      result.put(Integer.parseInt(key), Long.parseLong(properties.getProperty(key)));
    }
    return result;
  }

  private void writeCheckpoints(Map<Integer, Long> offsets) throws IOException {
    Path file = Path.of(checkpointFile).toAbsolutePath();
    Files.createDirectories(file.getParent());
    Properties properties = new Properties();
    offsets.forEach(
        (bucket, offset) -> properties.setProperty(bucket.toString(), offset.toString()));
    Path temporary = Files.createTempFile(file.getParent(), "fraud-offsets-", ".tmp");
    try {
      try (var out = Files.newOutputStream(temporary)) {
        properties.store(out, "Fluss fraud consumer offsets");
      }
      Files.move(
          temporary, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } finally {
      Files.deleteIfExists(temporary);
    }
  }

  @PreDestroy
  void stop() {
    running = false;
    if (worker == null) return;
    worker.shutdownNow();
    try {
      if (!worker.awaitTermination(10, TimeUnit.SECONDS))
        LOG.warn("Consumer did not stop within 10 seconds");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
