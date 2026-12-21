# CartZeus

CartZeus prepares shopping events for fraud review. Spark saves every Kafka message in **Bronze** and keeps valid, distinct events in **Silver**. Both tables use Delta Lake.

[Architecture (PDF)](docs/cartzeus-architecture.pdf) · [Bronze](docs/bronze.md) · [Silver](docs/silver.md) · [Live lab](lab/README.md)

## M1 demo

Open Docker Desktop with 6 GB available. Run this from the repository root.

```sh
docker compose up --exit-code-from demo
```

![First run, 24 messages in Bronze. Two retries and one broken message are filtered out, leaving 21 unique purchases in Silver.](docs/demo.svg)

The demo restarts the streams and replays all 24 messages. Bronze grows to **48** rows. Silver stays at **21**.

Look for **All M1 checks passed.** Both containers stop automatically. You can run it again without touching the live lab.

[What the demo checks](docs/demo.md) · [View the M1 tag](https://github.com/Selim-Abouleila/CartZeus/tree/m1-cartzeus)

## Why retries matter

Our planned alert flags five or more purchases by one user in a fixed ten-second window. Four purchases and one retry should count as four.

---

Lab and notebooks adapted from the [EFREI Big Data course](https://github.com/mngenius/efrei-bigdata-course/tree/2d3e528140096da99a4451c0f7797ad0a0199516).
