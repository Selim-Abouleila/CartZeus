# The M1 demo

Open Docker Desktop. In the folder that contains `compose.yaml`, run this command.

```sh
docker compose up --exit-code-from demo
```

Docker starts a temporary Kafka broker and a Spark job. The first run may take a few minutes to download and build the images. You don't need Python or Java on your laptop.

## What to expect

| Step | Bronze | Silver |
| --- | ---: | ---: |
| Send 24 messages | 24 | 21 |
| Restart both streams without sending anything | 24 | 21 |
| Send the same messages again | 48 | 21 |

1. **First run.** Two messages repeat earlier purchases and one contains broken JSON. Silver keeps 21 unique purchases.
2. **Restart.** Spark reopens both checkpoints. The query IDs stay the same and neither table grows.
3. **Replay.** Kafka gives the new messages fresh offsets. Bronze stores them all. Silver recognises the event IDs and skips the retries.

The demo checks every original key and message in Bronze, then compares the purchase IDs in Silver. A wrong ID fails the check even if the total is right.

## How to read the result

- **Startup.** Kafka may say `Coordinator load in progress` as it gets ready. Wait for `Kafka acknowledged 24 messages`.
- **Success.** Look for `All M1 checks passed.` and exit code `0`. Compose can print `Aborting on container exit` as it stops Kafka.
- **Failure.** A `FAIL` line names the failed check. Run `docker compose logs demo` for details. The Spark step has a five-minute timeout.

Each run uses its own temporary data. The [live lab](../lab/README.md) keeps its own tables and checkpoints.

[Demo code](../process/demo.py) · [Simulator scenarios](../lab/simulator/README.md) · [Project overview](../README.md)
