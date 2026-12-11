# Relay

Relay is a self-hosted webhook delivery service built with Go and PostgreSQL. A publisher submits an event for an operator-approved endpoint. The API returns `202 Accepted` after PostgreSQL commits the event and its delivery. A separate worker signs the payload, sends it, and records each attempt.

## Delivery guarantees

- **Safe submission retries.** If the API response is lost, the publisher can repeat the same request with the same project-scoped `Idempotency-Key`, recipient, endpoint, and exact body bytes. Relay returns the original event and delivery IDs. Reusing the key with different content returns `409 Conflict`.
- **Stable payload and destination.** Each delivery retains its encoded payload and endpoint version. Editing an endpoint URL applies to future submissions. Workers check current endpoint authorization and signing-key availability before sending.
- **Bounded retries and crash recovery.** A worker claims a delivery under a lease. If the worker stops, another worker can reclaim it. Attempt and age limits bound retries, and a late result from an older worker cannot overwrite the current delivery state.

A receiver can commit its business operation and lose the HTTP response. Relay may then send the same event again. Receivers can use the stable event ID to deduplicate the operation in the same transaction that applies it. See the [delivery contract](docs/contract.adoc) and [HTTP API reference](api/openapi.yaml).

## Run the payment lab

From the repository root, run the synthetic payment lab with Docker Compose.

```sh
docker compose --profile demo run --build --rm payment-lab
```

The lab starts a publisher, Relay, and two merchant receivers in a disposable container. It exercises lost acknowledgements, worker crashes, and database outages, then compares producer intent, Relay delivery history, and merchant records. In one recorded run, all 41 events were accounted for. Relay recorded 36 acknowledged deliveries and five exhausted deliveries. One exhausted delivery still had a committed merchant effect. See the [recorded results](benchmarks/v1-v2-local.json).

## Run a local service

On Linux, install the Go version specified in `go.mod`, Make, OpenSSL, and Docker Compose. Initialize the development database and apply the schema.

```sh
scripts/dev-init
docker compose up -d --wait postgres
make build
bin/relay migrate
```

To send your first event, follow the [local fixture walkthrough](docs/stages/V1.md#operate-the-local-fixture). It provisions a project and signing key, starts the receiver, API, and worker, and submits an authenticated request.

By default, `bin/relay api` listens on `127.0.0.1:8080` and `bin/relay worker` on `127.0.0.1:8081`. Both expose `/livez`, `/readyz`, and `/metrics`. Use the API's `GET /v1/deliveries/{id}` endpoint to inspect a delivery's state, next eligible time, and attempt history. For the optional Prometheus, Grafana, and Tempo stack, see the [diagnostics guide](docs/stages/V2.md#diagnostics).

## Development checks

| Command | What it verifies |
| --- | --- |
| `make check` | Go formatting, static analysis, race-enabled tests, and compilation |
| `make smoke` | Schema readiness and recovery across a PostgreSQL restart |
| `make vuln` | Go vulnerability findings for the selected toolchain and dependencies |

To run the payment lab directly on Linux, install Python 3.11 or later with virtual environment support and the PostgreSQL 18 client and server tools. Put `initdb` and `pg_ctl` on your path and run as a regular user.

```sh
python3 -m venv .dev/demo-env
.dev/demo-env/bin/pip install -r demo/requirements.txt
make lab DEMO_PYTHON=.dev/demo-env/bin/python
```
