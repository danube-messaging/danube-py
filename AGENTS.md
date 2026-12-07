# AGENTS.md — `danube-py`

Guidance for coding agents maintaining the Python async client SDK for Danube Messaging.

## Reference Source of Truth

- **Protocol & client behavior**: `../danube/danube-core/proto/` (`DanubeApi.proto`, `SchemaRegistry.proto`) and `../danube/danube-client/src/` (Rust reference client).
- When bringing `danube-py` up to date with `danube`:
  1. Copy `DanubeApi.proto` and `SchemaRegistry.proto` verbatim into `danube/proto/`.
  2. Regenerate protobuf/gRPC Python files with `.venv/bin/python -m grpc_tools.protoc` and fix package imports:
     ```bash
     python -m grpc_tools.protoc --proto_path=danube/proto --python_out=danube/proto --grpc_python_out=danube/proto danube/proto/DanubeApi.proto
     python -m grpc_tools.protoc --proto_path=danube/proto --python_out=danube/proto --grpc_python_out=danube/proto danube/proto/SchemaRegistry.proto
     sed -i 's/^import DanubeApi_pb2/from danube.proto import DanubeApi_pb2/' danube/proto/DanubeApi_pb2_grpc.py
     sed -i 's/^import SchemaRegistry_pb2/from danube.proto import SchemaRegistry_pb2/' danube/proto/SchemaRegistry_pb2_grpc.py
     ```
  3. Inspect `../danube/danube-client/src/` for matching retry, health check, auth, lookup, producer, consumer, and schema registry semantics.

## Local Virtual Environment

- Always use a gitignored `.venv/` (already listed in `.gitignore`) for local installs and pytest:
  ```bash
  python3 -m venv .venv
  .venv/bin/pip install -e ".[dev]"
  ```
- Never commit `.venv/`, `*.egg-info/`, or `__pycache__/`.

## Repository Layout

- `danube/` — async Python SDK (`danube-client`):
  - `client.py` — `DanubeClient`, `DanubeClientBuilder`, `request_reply`, `resolve_topic_broker`, `get_broker_channel`, `get_service_channel`, async context manager.
  - `producer.py` / `topic_producer.py` — partition auto-discovery when `partitions == 0`, `with_reliable_dispatch()`, bounded retry recovery, FNV-1a key routing.
  - `consumer.py` / `topic_consumer.py` — `InitialPosition`, graceful `close()` calling `CloseConsumer` (2s timeout, ignores `UNIMPLEMENTED`), `extend_lease`, `report_progress`, `cancel_task_tree`.
  - `attributes.py` — `ATTR_*` constants and typed getters for `x-danube-*` attributes.
  - `schema.py` / `schema_registry_client.py` — `SubjectSummary`, `list_subjects()`, schema registration/validation.
  - `health_check.py`, `retry_manager.py`, `connection_manager.py`, `lookup_service.py`, `auth_service.py`, `message_router.py`.
- `tests/` — fast offline unit tests (no broker required).
- `integration_tests/` — end-to-end pytest-asyncio tests against a live Danube broker (`docker/docker-compose.yml`).
- `docker/` — single-node Danube v0.19+ broker (`ghcr.io/danube-messaging/danube:latest` with `up cluster --single-node`, no YAML config).
- `examples/` — runnable Python examples (`py_compile` to syntax-check).

## Conventions & Guardrails

- **Python `>=3.10` + `asyncio` / `grpc.aio`**: Keep `ConsumerOptions`, `ProducerOptions`, `ConnectionOptions`, and `TopicConsumer` defaults backwards-compatible (`initial_position=InitialPosition.LATEST`).
- **Health check stability**: `HealthCheckService` uses a 5s RPC timeout and continues looping on transient RPC errors; cancel old `_health_task` and clear `stop_event` before starting a new health check on resubscribe/recreate.
- **FNV-1a hashing**: `_fnv1a_hash` in `danube/message_router.py` uses unsigned 64-bit arithmetic (`& 0xFFFFFFFFFFFFFFFF`) matching Rust/Go/Java.
- **Testing commands**:
  - Unit tests: `.venv/bin/pytest tests/ -v`
  - Integration tests (start `docker/` first, tear down with `docker compose down -v` afterward): `.venv/bin/pytest tests/ integration_tests/ -v --timeout=120`
  - Syntax check examples: `.venv/bin/python -m py_compile examples/*.py`

## Release Process (PyPI)

PyPI publishing is automated via `.github/workflows/publish.yml` using PyPI Trusted Publishing on `v*` tags:
1. Bump `[project].version` in `pyproject.toml` (and check any version references).
2. Run unit and integration tests cleanly.
3. Tag `vX.Y.Z` (must match `pyproject.toml` version) and push `main` + the tag to GitHub (`git tag vX.Y.Z && git push origin main --tags`).
4. Agents may prepare version bumps and run tests, but must **never** push release tags or publish to PyPI unless explicitly requested.

