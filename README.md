# Relay

Relay is a self-hosted webhook delivery service built with Go and PostgreSQL. A publisher submits an event to one operator-approved endpoint or to the matching subscriptions of **one recipient**. Relay returns `202 Accepted` after PostgreSQL commits the event, exact outbound body bytes and every delivery intent. Separate workers sign and deliver each target independently.

V5 supports local development and access-controlled synthetic staging. Keep the API, diagnostics, database and operator credentials private. Public onboarding, arbitrary destinations and production recovery are outside this release.

## Run the payment lab

```sh
docker compose --profile demo run --build --rm payment-lab
```

The disposable lab runs V1 through V5. It checks lost responses and worker crashes, competes for fleet capacity, rotates and revokes keys, tests cleanup boundaries and sends one merchant's payment to two independent projections. One projection acknowledges while the other exhausts its retries. Redrive repairs the failed projection with the original event ID. The reconciler compares producer, Relay and merchant records and must also detect a deliberately removed effect.

In the [recorded failure run](benchmarks/v1-v2-local.json), all 41 payments were accounted for. One exhausted delivery still had a committed merchant effect.

## Run a local service

On Linux, install the Go version in `go.mod`, Make, OpenSSL and Docker Compose. Initialize the development database and apply the schema.

```sh
scripts/dev-init
docker compose up -d --wait postgres
make build
bin/relay migrate
```

For an existing database, stop older roles before migration. Schema 5 includes a forward-only payload migration. Allow space for a copy of retained bodies. Start the API, worker and receiver using the [local fixture walkthrough](docs/stages/V1.md#operate-the-local-fixture). The API listens on `127.0.0.1:8080` and the worker on `127.0.0.1:8081`. Both expose `/livez`, `/readyz` and `/metrics`. Use matching `RELAY_PROFILE` settings across roles and the CLI.

## Choose the delivery targets

The original `POST /v1/recipients/{recipient}/endpoints/{endpoint}/events` returns one event ID and delivery ID. For subscription delivery, use the fixture shell variables and register an exact type on each intended endpoint.

```sh
bin/relay operator subscribe "$project" "$recipient" "$endpoint" sample
curl -sS -H "Authorization: Bearer $(cat .dev/token)" \
  -H 'Idempotency-Key: subscribed-1' -H 'Content-Type: application/json' \
  --data-binary '{"type":"sample","schema_version":"1","occurred_at":"2026-12-13T00:00:00Z","data":{}}' \
  "http://127.0.0.1:8080/v1/recipients/$recipient/events"
```

The response records `targeted` with up to 20 endpoint, version and delivery IDs, or `no_targets` with an empty list. Disabled matches are listed separately. A 21st enabled target rejects the entire request. Unsubscribing affects future submissions. Disabling an endpoint also prevents new dispatch authorization for retained work.

- **Retry a lost response** with the same project-scoped `Idempotency-Key`, selector, recipient and exact input bytes. While the key is retained, a matching replay returns the original decision even after subscription edits or payload cleanup. Changed input returns `409`. Quota refusal returns `429` with `Retry-After`.
- **Deduplicate effects** by event ID in each receiver projection. A receiver can commit and lose its response. Automatic retries and operator redrive reuse the original message ID and body.
- **Inspect progress** with the same bearer token at `GET /v1/events/{id}`, `GET /v1/deliveries` and `GET /v1/deliveries/{id}`. Inspect the pinned version, eligibility, deadline, blocking reason, attempts and late observations. See the [HTTP contract](api/openapi.yaml).

## Operate the queue

PostgreSQL coordinates worker slots across processes. Eligible projects take turns, then recipients within each project. New work, retries and recovery share dispatch opportunities. A lease reserves one attempt. If a worker stops, another can reclaim the delivery within its age and attempt limits. A late result cannot overwrite a newer attempt. An earlier request may still be in flight after its lease is reclaimed.

```sh
bin/relay operator reconcile
bin/relay operator audit "$project"
bin/relay operator cleanup "$project" preview
bin/relay operator cleanup "$project" apply
```

Schedule repeated bounded cleanup passes per project. Payloads expire after seven days, attempt details after 14 days from terminal state, and idempotency records after at least 30 days. Retained references can extend that last window. After deletion a key can create a new event.

| Guide | What it covers |
| --- | --- |
| [Delivery contract](docs/contract.adoc) and [diagnostics](docs/stages/V2.md#diagnostics) | Admission, signing, retries and telemetry |
| [V3 fleet](docs/stages/V3.md) | Connection budget, lease fencing and [measured isolation costs](benchmarks/v3-local.jsonl) |
| [V4 operations](docs/stages/V4.md) | Disable, cancel, rotate, revoke, redrive and cleanup |
| [V5 routing](docs/stages/V5.md) | Snapshot semantics, merchant projections and [fan-out measurements](benchmarks/v5-local.jsonl) |

## Development checks

| Command | What it verifies |
| --- | --- |
| `make check` | Go formatting, static analysis, race-enabled tests and compilation |
| `make smoke` | Schema readiness and recovery across a PostgreSQL restart |
| `make vuln` | Go vulnerability findings for the selected toolchain and dependencies |

For the native lab, install Python 3.11 or later with virtual environment support and the PostgreSQL 18 client and server tools. Put `initdb` and `pg_ctl` on your path and run as a regular user.

```sh
python3 -m venv .dev/demo-env
.dev/demo-env/bin/pip install -r demo/requirements.txt
make lab DEMO_PYTHON=.dev/demo-env/bin/python
.dev/demo-env/bin/python tests/scenarios/lab.py compare
```

The last command compares bounded due-order, capped and fair scheduling at four total worker slots. It uses the failure-lab binary. Production builds expose only the coordinated scheduler.
