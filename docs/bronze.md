# Bronze

Bronze saves one row for every message on the Kafka topic `clicks`. It keeps retries and broken JSON. If the cleaning rules change, we can run them again on the original messages.

## What we save

| Column | Meaning |
| --- | --- |
| `key` | The user ID sent by the simulator. |
| `raw` | The original message as text. |
| `topic`, `partition`, `offset` | Where to find this message in Kafka. |
| `kafka_time` | The Kafka timestamp. The event’s own time is inside `raw`. |

## One purchase, three messages

Imagine the shop sends purchase A with an amount of −150. It corrects the amount to 150, then sends the correction again.

Bronze keeps all three messages. Each has a different Kafka offset, even though they share the same `event_id`. [See which one Silver keeps.](silver.md#one-purchase-three-messages)

## After a restart

On the first run, Spark reads from the earliest available offset in each partition. In the live lab, Kafka keeps messages for about 24 hours.

Spark saves its progress in a checkpoint. On restart it uses that checkpoint to continue where it left off.

| Live lab | Path inside Docker |
| --- | --- |
| Delta table | `/data/cartzeus/bronze/clicks` |
| Checkpoint | `/data/cartzeus/chk/bronze_clicks` |

[Bronze code](../process/bronze.py) · [Silver guide](silver.md) · [Run the demo](../README.md#verify-the-pipeline)
