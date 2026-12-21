# Live lab

Use the [M1 demo](../README.md#verify-the-pipeline) for a quick check. Use this lab to watch new events arrive in Spark and keep the Delta tables between sessions.

## Start the pipeline

Open Docker Desktop with 6 GB available. Stop the course lab first if it uses the same ports. From the repository root, run these commands.

```sh
cd lab
docker compose --profile sim up -d --build
docker compose exec spark python /home/jovyan/process/silver.py
```

The [simulator](simulator/README.md) sends shopping events to Kafka. `silver.py` starts **both** streams. Keep this terminal open and run one copy of the pipeline at a time.

## Watch the data

Open [Structured Streaming](http://localhost:4040/StreamingQuery/) while Spark is running. Look for `bronze` and `silver`.

- **Input and processing rates** show whether Spark is keeping up.
- **Batch duration** shows how long each batch takes. Each stream aims to start one every five seconds.
- **State rows** in Silver show how many event IDs Spark still remembers.

To run only Bronze, stop the current job first. From `lab/`, run `docker compose exec spark python /home/jovyan/process/bronze.py`.

## Take a break

Press **Ctrl+C** to stop Spark, then run this from `lab/`.

```sh
docker compose --profile sim stop
```

Use `stop` to keep the Kafka container. In this lab, `down` removes it and can leave checkpoints pointing to messages that no longer exist. Kafka keeps messages for about 24 hours.

On Windows, quit Docker Desktop to free memory. Use `wsl --shutdown` only when all your other WSL work is finished.

## Local services

Run `docker compose ps -a` to check the services. `kafka-init` exits with code 0 after creating the topics.

| Service | Address | Notes |
| --- | --- | --- |
| Spark UI | [Structured Streaming](http://localhost:4040/StreamingQuery/) | Available during the job |
| Kafka | `localhost:29092` | Containers use `kafka:9092` |
| JupyterLab | [Course notebooks](http://localhost:8888/lab?token=efrei) | Open `work/` with token `efrei` |
| Grafana | [Example sales dashboard](http://localhost:13000/d/shop-revenue/shop-revenue-lab-5) | Course example from Lab 5 |
| PostgreSQL | `localhost:5433` | Database `shop`, user and password `lab` |
| Redis | `localhost:6379` | Temporary cache, 128 MB limit |
| Example API | `localhost:8000` | Start the Lab 5 API first |

The [Compose file](docker-compose.yml) binds ports to `127.0.0.1`. These credentials are for local use. Delta tables and checkpoints use `cartzeus_lakehouse`. PostgreSQL uses `cartzeus_pgdata`.

## Docker settings

Memory limits are 3 GB for Spark, 768 MB for Kafka, 512 MB for Grafana, 256 MB each for PostgreSQL and Redis, and 128 MB for the simulator. Docker allocates memory as needed.

The defaults are PostgreSQL 16 Alpine, Redis 7 Alpine and Grafana 11.2.0. Put local changes in `lab/docker-compose.override.yml`, which Git ignores.

[Prerequisites](PREREQUISITES.md) · [Windows check](tools/check_prereqs.ps1) · [Mac and Linux check](tools/check_prereqs.sh) · [Project overview](../README.md)
