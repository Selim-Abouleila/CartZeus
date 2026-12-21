# CartZeus simulator

[simulator.py](simulator.py) sends shopping events to Kafka `clicks`, keyed by `user_id`. Spark will produce `alerts` later.

Run these commands from [lab/](../).

```sh
docker compose --profile sim build simulator
# Preview locally without Kafka
docker compose --profile sim run --rm --no-deps simulator python simulator.py --demo --dry-run
# Send the demo once
docker compose --profile sim run --rm simulator python simulator.py --demo
```

**Demo.** Expect 24 messages, including one malformed record and two exact duplicates. That leaves 21 distinct purchases. The scenarios cover a burst, a duplicate, a split across two windows, a late purchase and a single expensive item. Only the burst and late cases reach five distinct purchases in one 10-second window.

**Replay.** Replace `--demo` with the printed `--demo-at <UTC timestamp>` to reuse the same event IDs. Use a recent timestamp when testing with a watermark.

**Live traffic.** For regular events, the simulator picks `view` (70%), `add_to_cart` (20%) or `purchase` (10%). It adds purchase bursts and retries separately. All three event types go to the `clicks` topic.

Start and stop the generator with these commands.

```sh
docker compose --profile sim up -d --build simulator
docker compose --profile sim stop simulator
```

Defaults in [Compose](../docker-compose.yml) generate about 20 events per second plus five purchases by one user every 45 seconds. Each valid JSON value includes `event_id`, UTC `event_time`, `user_id`, `session_id`, `event_type`, `product_id`, `category` and `country`. Only purchases include `amount`.

**Offline tests.** From the repository root, run `python -m unittest discover -s lab/simulator -v`.
