# Danube Test Cluster

Minimal single-broker setup (`ghcr.io/danube-messaging/danube:latest`, `v0.19+`) for running integration tests locally without external config files.

## Prerequisites

- Docker Engine 20.10+
- Docker Compose 2.0+

## Start

```bash
cd docker/
docker compose up -d
```

## Verify

```bash
docker compose ps
# The broker should show "Up" / "healthy"
```

## Run Integration Tests

```bash
# From the repository root (with .venv activated)
pytest integration_tests/ -v
```

The tests connect to `http://127.0.0.1:6650` by default. Override with:

```bash
DANUBE_BROKER_URL=http://your-host:6650 pytest integration_tests/ -v
```

## Stop

```bash
docker compose down -v   # -v removes volumes for a fresh start
```

## Architecture

- **Single-node `danube up cluster --single-node`** — zero YAML config needed
- **Ports** — broker gRPC + Schema Registry on `6650`, Prometheus metrics on `9040`
- No TLS, no auth, local `/danube-data` volume storage
- Broker advertises as `127.0.0.1:6650` so topic lookups resolve from the host
