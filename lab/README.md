# CartZeus Docker lab

See the [project README](../README.md) for startup, service addresses, simulator use, memory limits and shutdown.

From this folder:

```sh
docker compose up -d --build
docker compose ps
```

Open http://localhost:8888/lab?token=efrei. PostgreSQL is exposed on localhost:5433; containers connect to postgres:5432.

The simulator is optional:

```sh
docker compose --profile sim up -d --build simulator
```

Stop this project with `docker compose --profile sim stop`. The course stack must be stopped before starting CartZeus because both use the same host ports.

Prerequisite checks, run before starting the services:

```powershell
powershell -ExecutionPolicy Bypass -File tools/check_prereqs.ps1
```

```sh
bash tools/check_prereqs.sh
```
