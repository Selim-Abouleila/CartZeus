# CartZeus

Real-time e-commerce fraud detection with Kafka, Spark Structured Streaming, and Delta Lake.

The Docker environment includes the CartZeus shopping simulator and reference notebooks. The standalone Spark detector and alert consumers are planned.

## Start the environment

Install Docker Desktop and give its Linux environment up to 6 GB of memory. Docker is the only runtime needed on the host. Existing Docker images and build layers are reused when compatible.

From this repository:

```sh
cd lab
docker compose up -d --build
docker compose ps
```

The first setup on a new computer downloads the missing images and builds the Spark image. Later starts can use `docker compose up -d`.

Kafka, PostgreSQL, Redis and Spark/Jupyter should become healthy; `kafka-init` finishing with exit code 0 is normal. Grafana should be running.

The course environment uses the same localhost ports. Run one environment at a time: in the course repository's `lab/` folder, run `docker compose --profile sim stop` before starting CartZeus. This keeps the course containers and data available for later use.

| Service | Address | Notes |
| --- | --- | --- |
| JupyterLab | http://localhost:8888/lab?token=efrei | Token: `efrei`; notebooks are under `work/` |
| Spark UI | http://localhost:4040 | Appears after a notebook or job creates a Spark session |
| Grafana | http://localhost:3000/d/shop-revenue/shop-revenue-lab-5 | No login; the supplied dashboard reads the example sales KPI table |
| PostgreSQL | `localhost:5433` | Database `shop`, user/password `lab` |
| Redis | `localhost:6379` | Cache, limited to 128 MB; persistence is disabled |
| Kafka | `localhost:29092` | Containers use `kafka:9092` |
| Example API | `localhost:8000` | Responds only after the Lab 5 API is started |

These credentials are for local development. Published ports are bound to `127.0.0.1`.

## Produce shopping events

From `lab/`, run `docker compose --profile sim up -d --build simulator` to stream events to `clicks`. See the [simulator guide](lab/simulator/README.md) for the 24-message demo, replay and shutdown.

Open a notebook in Jupyter and run its setup cell before the exercise cells. Notebooks are reference exercises; starting the containers alone does not run a fraud-detection pipeline. The Grafana dashboard gets data when a job populates PostgreSQL's `revenue_per_minute` table.

As the project develops, place standalone Spark jobs in `process/`, consumer services in `serve/`, and architecture documents in `docs/`.

## Run Bronze

From `lab/` with the stack running, start [Bronze](process/bronze.py) in a terminal. Press Ctrl+C to stop it.

```sh
docker compose exec spark python /home/jovyan/process/bronze.py
```

Bronze appends every Kafka message to `/data/cartzeus/bronze/clicks` in Delta format, including duplicates and malformed JSON. Spark resumes from `/data/cartzeus/chk/bronze_clicks` on restart.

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
