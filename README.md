# CartZeus

CartZeus processes shopping events for real-time fraud detection. M1 streams Kafka `clicks` into two Delta tables with Spark Structured Streaming. [One-page architecture diagram](docs/cartzeus-architecture.pdf)

## M1 demo

Use Docker Desktop with 6 GB available to Docker. Stop the course lab first if it uses the same ports. From the repository root, start the services and send one batch of demo events.

```sh
cd lab
docker compose up -d --build
docker compose --profile sim build simulator
docker compose --profile sim run --rm simulator python simulator.py --demo
docker compose exec spark python /home/jovyan/process/silver.py
```

The last command starts both streams in one Spark session. [Bronze](process/bronze.py) appends the raw Kafka messages. [Silver](process/silver.py) validates events and deduplicates by `event_id`. Only purchases require a positive amount. The six-minute watermark covers the simulator's delays of up to four minutes.

Wait for both queries to process data in the [Spark UI](http://localhost:4040) under **Structured Streaming**. Press Ctrl+C to stop the job, then check the saved tables from `lab/`.

```sh
docker compose exec -w /home/jovyan/process spark python -c "
from bronze import get_spark
spark = get_spark()
for layer in ['bronze', 'silver']:
    rows = spark.read.format('delta').load(f'/data/cartzeus/{layer}/clicks')
    print(layer, rows.count())
spark.stop()
"
```

With empty storage and one demo, expect **24 Bronze rows and 21 Silver rows**. Two duplicate copies and one malformed message stay in Bronze. Both queries resume from separate checkpoints under `/data/cartzeus/chk/` on restart.

## Live traffic

From `lab/` with the services running, start the [simulator](lab/simulator/README.md) and run the same pipeline. Run only one copy of the pipeline at a time.

```sh
docker compose --profile sim up -d --build simulator
docker compose exec spark python /home/jovyan/process/silver.py
```

For Bronze alone, run `docker compose exec spark python /home/jovyan/process/bronze.py`.

## Local services

Use `docker compose ps -a` to check the services. The one-time `kafka-init` task exits with code 0 after creating the topics. The reference notebooks and Grafana sales dashboard are course examples.

| Service | Address | Notes |
| --- | --- | --- |
| JupyterLab | http://localhost:8888/lab?token=efrei | Token: `efrei`; notebooks are under `work/` |
| Spark UI | http://localhost:4040 | Appears after a notebook or job creates a Spark session |
| Grafana | http://localhost:13000/d/shop-revenue/shop-revenue-lab-5 | No login; the supplied dashboard reads the example sales KPI table |
| PostgreSQL | `localhost:5433` | Database `shop`, user/password `lab` |
| Redis | `localhost:6379` | Cache, limited to 128 MB; persistence is disabled |
| Kafka | `localhost:29092` | Containers use `kafka:9092` |
| Example API | `localhost:8000` | Responds only after the Lab 5 API is started |

These credentials are for local development. Published ports are bound to `127.0.0.1`.

## Stop and retain your work

From `lab/`:

```sh
docker compose --profile sim stop
```

Notebook files live in this repository. Delta data and PostgreSQL use separate `cartzeus_lakehouse` and `cartzeus_pgdata` Docker volumes; they are not copied from the course environment or committed to Git. Redis is a temporary cache.

To release the Docker VM's memory on Windows after stopping your work, quit Docker Desktop and run `wsl --shutdown` when no other WSL work is needed.

## Configuration and resources

The shared Compose project is named `cartzeus`, giving it its own containers, network and volumes. Spark and simulator builds use project-specific image names and can reuse existing Docker build layers.

Memory ceilings: Kafka 768 MB, PostgreSQL 256 MB, Spark/Jupyter 3 GB, Redis 256 MB, Grafana 512 MB, optional simulator 128 MB. These are limits, not preallocated RAM.

Machine-specific image or port overrides may go in `lab/docker-compose.override.yml`, which Git ignores. The committed defaults use PostgreSQL 16 Alpine, Redis 7 Alpine and Grafana 11.2.0. Optional Grafana plugin downloads are disabled.

## Layout

```text
docs/                  One-page architecture PDF and editable diagram
process/               Bronze and Silver Spark scripts
lab/
  docker-compose.yml    Local services, memory limits and named volumes
  spark/                Spark + Delta + Kafka connectors and Python clients
  simulator/            Shopping event producer, replay scenarios and offline tests
  postgres/             Initial KPI table
  grafana/              PostgreSQL datasource and example dashboard
  notebooks/            Clean Lab 1-5 exercises and helper functions
  tools/                Prerequisite checks
```

## Course source

The lab setup and reference notebooks are adapted from [mngenius/efrei-bigdata-course](https://github.com/mngenius/efrei-bigdata-course), commit `2d3e528140096da99a4451c0f7797ad0a0199516`, following the course instruction to copy `lab/` into a separate team repository. The original course material remains attributed to its authors.

Personal completed notebooks, notebook outputs, local overrides, backups, caches and generated datasets are excluded from this initial setup commit.
