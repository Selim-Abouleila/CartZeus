# M1 questions for SELIM

## 1. How does a purchase reach Silver?

<details>
<summary>Show answer</summary>

Our Python simulator sends views, cart additions and purchases to Kafka’s `clicks` topic. Kafka retains messages so Spark can catch up after downtime.

Spark processes events in parallel using two streams with five-second triggers. Both write Delta tables.

- **Bronze** saves the raw text, even broken JSON, with the Kafka key, topic, partition, offset and timestamp.
- **Silver** reads Bronze, parses the JSON, validates events and removes duplicates by `event_id`.

</details>

## 2. Why choose Delta Lake over CSV, JSON or plain Parquet?

<details>
<summary>Show answer</summary>

Delta adds a transaction log, schema checks and ACID transactions to columnar Parquet files. Silver sees only committed Bronze batches, even during a write.

We can **replay** raw Bronze events to rebuild Silver. **Time travel** lets us read an older table version while its log and data files still exist.

</details>

## 3. Spark commits 1,000 rows to Bronze, then crashes before recording batch completion. Will it write them twice?

<details>
<summary>Show answer</summary>

With the same checkpoint, Spark retries the unfinished batch. Delta recognises the query ID and batch ID and skips the committed write. Bronze gains **1,000 rows total**. The write is idempotent because retrying it leaves the same result.

</details>

## 4. Kafka receives the same €150 purchase three times. What does each layer keep?

<details>
<summary>Show answer</summary>

**Kafka keeps 3 messages, Bronze keeps 3 rows and Silver keeps 1.** Each message has a different Kafka offset. Within the watermark, Silver recognises the shared ID using `dropDuplicatesWithinWatermark(["event_id"])`. Summing Bronze would give €450, overstating revenue by €300.

</details>

## 5. The latest valid event time is 14:30. Which events pass the six-minute watermark?

<details>
<summary>Show answer</summary>

Once the watermark reaches **14:24**, these valid, distinct events arrive at 14:31.

| Event time | Silver |
| --- | --- |
| A (14:29), B (14:25), E (14:28) | Keeps all three |
| C (14:20), D (14:23) | Drops both as too late |

Bronze keeps all five. Event time is when the action happened. Processing time is when Spark handles it.

We allow four minutes for simulator delays plus two minutes of margin. The watermark lets Spark forget old IDs to limit memory use.

</details>

## 6. Why validate before removing duplicates?

<details>
<summary>Show answer</summary>

Bronze stores all three messages with ID `ABC123`. They arrive in separate batches within the watermark.

| Time | Amount | Silver |
| --- | ---: | --- |
| 14:00:00 | −€150 | Rejects the invalid purchase |
| 14:00:10 | €150 | Keeps the correction |
| 14:00:15 | €150 | Skips the retry |

Checking duplicates first could let the invalid purchase block the correction. Only purchases require a positive amount. Views and cart additions can have a null amount.

</details>

## 7. What changes if we delete the Bronze checkpoint before restarting?

<details>
<summary>Show answer</summary>

A **Spark checkpoint** saves a query’s ID, source offsets, completed batches and processing state. **Delta’s `_delta_log`** records what the table has committed.

Each stream needs its own checkpoint. Bronze tracks Kafka offsets. Silver tracks progress through Bronze and remembers event IDs.

Kafka still holds all 100,000 messages. Bronze has 100,000 rows. No new messages arrive.

| Restart | Bronze rows | Why |
| --- | ---: | --- |
| Both checkpoints intact | 100,000 | Spark resumes where it stopped. |
| Bronze checkpoint deleted | 200,000 | Spark gets a new query ID, reads from `earliest` and appends every message again. Delta sees a new writer. |

</details>

## 7.1. What if we keep the query name but use an empty checkpoint folder?

<details>
<summary>Show model answer</summary>

`queryName` is a label. Spark recovers the `queryId` from the checkpoint it opens. An empty folder means a new ID, so Bronze reaches **200,000 rows**.

</details>

## 8. Why does the M1 demo finish with 48 Bronze rows and 21 Silver rows?

<details>
<summary>Show model answer</summary>

| Step | Bronze | Silver | Why |
| --- | ---: | ---: | --- |
| Send 24 messages | 24 | 21 | Silver rejects one broken message and skips two retries. |
| Restart both streams | 24 | 21 | Both recover their checkpoints. No new messages arrive. |
| Republish the same 24 messages | 48 | 21 | Kafka assigns new offsets. Silver recognises the same IDs. |

The demo checks the raw messages and exact purchase IDs across restart and replay. It cannot guarantee that every purchase always counts once. Resending those 21 purchases with new IDs inside the watermark would bring Silver to **42**.

</details>
