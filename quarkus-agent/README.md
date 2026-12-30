# Agentic fraud investigation with Quarkus and Apache Fluss

This project replaces the manual investigation REST endpoint with a **background Fluss primary-key changelog consumer**. No Fluss Gateway, Python, or HTTP/SSE ingestion is used.

## Flow

Flink detects fraud and upserts a 12-column enriched fraud event to a Fluss primary-key table with PK `(accountId, transactionId)` and bucket key `accountId`. `FraudEventConsumer` reads it with the Fluss Java client, invokes `InvestigationService`, which calls the LangChain4j/Ollama agent, then upserts the report into `fraud_investigations` (PK: `transactionId`). After persistence, the consumer checkpoints the next offset for that bucket.

## Fraud table schema expected (ordered)

1. `transactionId BIGINT`
2. `accountId BIGINT`
3. `name STRING`
4. `amount DECIMAL(10,2)`
5. `createdAt BIGINT` (epoch milliseconds)
6. `previousTransactionCount1h BIGINT`
7. `previousAverageAmount1h DECIMAL(18,2)`
8. `previousMaximumAmount1h DECIMAL(18,2)`
9. `currentTransactionCount1h BIGINT`
10. `currentTotalAmount1h DECIMAL(18,2)`
11. `currentAverageAmount1h DECIMAL(18,2)`
12. `currentMaximumAmount1h DECIMAL(18,2)`

If your actual schema order or decimal precision differs, update `FraudEventConsumer.decode`.

## Run

Requires Java 21 and Maven. Configure the Fluss cluster and database/table names in `src/main/resources/application.properties`. The defaults are examples and must be checked against your project. Run `ollama pull qwen3:1.7b`, then `mvn quarkus:dev`. The agent starts consuming automatically after the investigation table is created.

For Docker Compose, merge `docker-compose.agent.yaml` into your existing Compose setup and use a persistent volume at `/app/data` for checkpoint durability. Pull the Ollama model before starting the agent.

## Reliability and limitations

- A single consumer instance is supported. It sequentially investigates events, so LLM inference naturally provides backpressure.
- The checkpoint is a local file, not a Fluss consumer group. Only one process may use it; persist it on a volume. Checkpoints are saved after the investigation table upsert has been flushed.
- First startup defaults to earliest retained records. `latest` is deliberately rejected without explicit latest-offset resolution. Configure a checkpoint if you want a specific start offset.
- If an investigation fails, the consumer restarts from the last committed offsets. A poison event will block progress. No dead-letter queue is implemented.
- A crash between report upsert and checkpoint can repeat LLM inference. The report table's primary key prevents duplicate rows but does not prevent repeated computation.
- Two tools are exposed: `getAccount(account_id)` and `getFraudHistory(account_id, current_transaction_id)`. The latter performs a Fluss prefix lookup by account ID and returns up to 10 most recent frauds excluding the current transaction. It fetches all matching rows before limiting, so an account with very large fraud history can still incur significant lookup cost. The account lookup tool is optional. The event already contains Flink-computed one-hour statistics, so no transaction history scan is necessary.
- Existing table compatibility is not validated on startup, and Iceberg tiering is not configured here.
- No SSE endpoint: SSE would be for broadcasting results to a browser, not consuming Fluss.

## Verification status

Files were assembled and syntax-checked where possible, but Maven and Fluss are unavailable in the execution environment. Compile and integration-test with your exact Fluss client version before relying on it. In particular verify scanner method names and table bucket/offset accessors.

## References

- https://fluss.apache.org/docs/apis/java/
- https://docs.quarkiverse.io/quarkus-langchain4j/dev/guide-ollama.html

## Required Flink-side changes

- Recreate/migrate the existing `fraud` table as a primary-key table with `.primaryKey(ACCOUNT_ID, TRANSACTION_ID)` and `.distributedBy(4, ACCOUNT_ID)`.
- Preserve the 12 existing column positions. `FraudEventConsumer.decode` assumes those positions.
- Change the Flink fraud sink from append to **upsert**.
- Ensure the PK changelog mode emits row changes expected by the consumer. This implementation acts on INSERT and UPDATE_AFTER only; UPDATE_BEFORE/DELETE offsets are skipped and checkpointed.
- Keep Flink fraud detection and one-hour statistics unchanged.
- Changing a log table to a PK table requires recreation or migration; do not assume in-place conversion.

## Limitations

- Prefix lookups return matching fraud rows, not a server-side top-10 query. This demo sorts and limits client-side.
- A changelog update may re-trigger an investigation for the same transaction. `fraud_investigations` upsert remains idempotent at row level.
- Change type string names and exact Java client signatures need validation against the chosen Fluss 1.0 JAR.
