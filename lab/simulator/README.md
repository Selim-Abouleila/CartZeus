# CartZeus shopping simulator

[simulator.py](simulator.py) sends raw shopping events to the Kafka topic `clicks`. Spark will decide which purchases warrant review and publish those decisions to `alerts`. Running the simulator alone leaves `alerts` empty on a fresh broker.

## Try the 24-message demo

Run the following commands from [lab/](../). Docker is the only host requirement. The preview builds the simulator image and prints the raw values without starting Kafka.

```sh
docker compose --profile sim build simulator
docker compose --profile sim run --rm --no-deps simulator python -u simulator.py --demo --dry-run
```

To send the same scenarios to Kafka, run the following command. Compose starts the broker and initializes the topics if needed. Start any consumer configured for `latest` before sending the demo.

```sh
docker compose --profile sim run --rm simulator python -u simulator.py --demo
```

The producer exits after one set of messages. Look for `Kafka acknowledged 24 messages on clicks`. Diagnostics go to stderr. One payload is deliberately malformed, so a strict JSON parser will reject that line.

### What the detector should see

Each scenario has a separate user. The proposed rule flags five **distinct** purchases by one user in a fixed 10-second UTC window. The expected results below assume a fresh run and a six-minute event-time watermark.

| User prefix | Input in arrival order | Messages | Expected case |
| --- | --- | ---: | --- |
| `demo-burst-` | A, B, B, C, D, E in one window | 6 | Yes, five distinct purchases |
| `demo-duplicate-` | A, B, B, C, D in one window | 5 | No, four distinct purchases |
| `demo-split-` | Three just before a boundary and two just after | 5 | No, neither window reaches five |
| `demo-late-` | Four purchases, a newer one in another window, then the fifth older one | 6 | Yes, five in the older window |
| `demo-price-` | A single purchase of 1,999 | 1 | No, price alone is insufficient |
| `demo-bad-` | Truncated JSON | 1 | No, retain raw input in Bronze only |

That gives **24 raw records, 23 parseable records and 21 distinct valid purchases**. The future detector should flag two windows. Letters represent event IDs. A repeated B is the same payload twice. The late case moves event time backwards by four minutes on one key without a four-minute wait. Spark may read both records in the same batch, so use separate batches to test watermark eviction.

### Replay an exact input

`--demo` chooses the most recent 10-second UTC boundary and prints it as `--demo-at ...`. Pass that value back to reproduce the same keys, payloads and event IDs. A new boundary gives each demo user a new suffix. Repeating a demo in the same 10-second interval is a replay.

```sh
docker compose --profile sim run --rm --no-deps simulator python -u simulator.py --demo-at 2026-12-17T14:03:30Z --dry-run
```

For a live replay, use the boundary from your recent run and remove `--dry-run`. Historical timestamps may be older than Spark's watermark. Kafka assigns fresh offsets to each replay. With deduplication state still available, the replay should produce no new Silver purchases.

## Continuous traffic

```sh
docker compose --profile sim up -d --build simulator
docker compose --profile sim logs -f simulator
```

Stop following logs with Ctrl+C. Then run `docker compose --profile sim stop simulator` to stop the producer or `docker compose --profile sim stop` to stop the stack. For a finite live run, use `docker compose --profile sim run --rm simulator python -u simulator.py --seconds 60`.

Live traffic mixes views (70%), cart additions (20%) and purchases (10%). The following Compose variables apply to continuous traffic. The demo has fixed inputs.

| Variable | Default | Meaning |
| --- | ---: | --- |
| `EVENTS_PER_SEC` | 20 | Approximate baseline rate before extra messages |
| `FRAUD_EVERY_SEC` | 45 | Seconds between bursts of five purchases by one user, or 0 to disable |
| `DUPLICATE_RATE` | 0.03 | Probability of repeating a valid message |
| `BAD_EVERY` | 100 | Add one malformed payload every N original events, or 0 to disable |
| `LATE_RATE` | 0.03 | Probability of backdating a baseline event |
| `LATE_MIN_SEC`, `LATE_MAX_SEC` | 60, 240 | Inclusive range for the delay in seconds |

## Event contract

The Kafka key is `user_id`. Each valid value is a UTF-8 JSON object. The first record from the fixed replay above looks like this.

```json
{
  "event_id": "8c35383b-4861-5f35-b033-4210c6fa75f9",
  "event_time": "2026-12-17T14:03:20.000Z",
  "user_id": "demo-burst-1797516210",
  "session_id": "s-demo-burst-1797516210-1403",
  "event_type": "purchase",
  "product_id": "sku-101",
  "category": "electronics",
  "country": "FR",
  "amount": 349.0
}
```

All fields are strings except the numeric `amount`, which is present only for purchases. Parse `event_time` as a UTC timestamp. Deduplicate by `event_id`. Several distinct purchases can share a timestamp. The other event types are `view` and `add_to_cart`.

For offline development with Python 3.10+ already available, run these from the repository root. No Kafka client is needed for either command.

```sh
python lab/simulator/simulator.py --demo --dry-run
python -m unittest discover -s lab/simulator -v
```
