# Silver

Silver reads the JSON in [Bronze](bronze.md), checks each event and saves the clean rows in Delta. Two purchases by the same user count separately if they have different event IDs.

## What we accept

- Readable JSON with a nonblank `event_id` and `user_id`, plus a valid `event_time`.
- An event type of `view`, `add_to_cart` or `purchase`.
- A positive `amount` for purchases. Views and cart additions can leave it empty.

## One purchase, three messages

In the Bronze example, these messages arrive in separate batches with the same `event_id`.

| Event time | Amount | What Silver does |
| --- | ---: | --- |
| 14:00:00 | −150 | Rejects the invalid amount. |
| 14:00:10 | 150 | Keeps the correction. |
| 14:00:15 | 150 | Skips the retry. |

We validate **before** checking for duplicates. Otherwise, Spark could remember the bad event and reject the correction as a retry.

## Why six minutes?

The simulator can send events up to four minutes late. We allow two extra minutes. Spark tracks the latest valid `event_time` and sets a watermark six minutes behind it.

If the latest time is 14:10, the watermark advances to 14:04. In the next batch, a new purchase from 14:06 can still count. One from 14:03 is too late.

As the watermark advances, Spark can forget old IDs. This limits how much it needs to keep in memory.

| Live lab | Path inside Docker |
| --- | --- |
| Delta table | `/data/cartzeus/silver/clicks` |
| Checkpoint | `/data/cartzeus/chk/silver_clicks` |

[Silver code](../process/silver.py) · [Bronze guide](bronze.md) · [Run the demo](../README.md#verify-the-pipeline)
