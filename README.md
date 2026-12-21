<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/cartzeus-icon-dark.png">
    <img src="docs/cartzeus-icon.png" alt="CartZeus" width="264">
  </picture>
</h1>

Spark turns Kafka messages into two Delta tables for fraud review. **Bronze** stores every message. **Silver** keeps valid, distinct events.

[Architecture (PDF)](docs/cartzeus-architecture.pdf) · [Bronze](docs/bronze.md) · [Silver](docs/silver.md) · [Live lab](lab/README.md)

## Run the pipeline

Open Docker Desktop with 6 GB available. From the project root, start the live [simulator](lab/simulator/README.md) and both Spark streams.

```sh
cd lab
docker compose --profile sim up -d --build
docker compose exec spark python /home/jovyan/process/silver.py
```

The simulator sends views, cart additions and purchases. Track both streams in the [Spark UI](http://localhost:4040/StreamingQuery/).

To stop, press **Ctrl+C** and run `docker compose --profile sim stop` in `lab/`.

## Verify the pipeline

Run the M1 demo from the project root (`cd ..` if you’re in `lab/`). It uses temporary data and stops automatically.

```sh
docker compose up --exit-code-from demo
```

![Bronze keeps 24 raw messages. Silver filters out two retries and one invalid message, leaving 21 valid events.](docs/demo.svg)

All 21 events in this demo are purchases. After a restart and replay, Bronze grows to **48** rows and Silver stays at **21**.

Look for **All M1 checks passed.** · [What the demo checks](docs/demo.md) · [M1 tag](https://github.com/Selim-Abouleila/CartZeus/tree/m1-cartzeus)

## Why retries matter

Our planned alert flags five or more purchases by one user in a fixed ten-second window. Four purchases and one retry should count as four.

---

Lab and notebooks adapted from the [EFREI Big Data course](https://github.com/mngenius/efrei-bigdata-course/tree/2d3e528140096da99a4451c0f7797ad0a0199516).
