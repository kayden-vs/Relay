# Relay

Relay is a self-hosted webhook delivery service built with Go and PostgreSQL. It lets healthy recipients keep receiving events when another recipient slows down, and tracks each delivery through retries and worker crashes.

[Run the short demo](#run-the-short-demo) · [Architecture](#how-delivery-works) · [Performance study](benchmarks/README.adoc) · [Recovery walkthrough](docs/runbooks/private.adoc)

## What happens when delivery goes wrong?

These results come from synthetic payment workloads on a single host.

- **One merchant slows down.** With four worker slots, [fair scheduling](docs/adr/fleet.adoc) cut healthy merchants’ p95 wait for a first attempt from **1.73 s to 21–26 ms** compared with dispatching in due-time order. Overall throughput fell, and Relay refused more submissions for the slow merchant.
- **A worker dies after the receiver commits.** In each of two crash tests, a replacement worker retried three deliveries after their leases expired. The receiver handled **248 HTTP requests** and [deduplicated retries](docs/receiver.adoc) so each of the **245 events** took effect once.
- **Independent verification.** After the queues drained, the verifier matched all **23,598 expected deliveries** across [38 recorded runs](benchmarks/v7-local.jsonl) to distinct effects in the receiver database.

## How delivery works

A publisher submits an event to one operator-approved endpoint or to the matching subscriptions of **one recipient**. Relay returns `202 Accepted` after PostgreSQL commits the event, exact outbound body bytes and every delivery intent. Separate workers sign and deliver each target independently.

Relay is designed for a trusted operator running a private service. There is no public signup, arbitrary URL submission or payment processing.

```mermaid
flowchart LR
  P[Capture] --> O[(Producer DB<br/>payments and outbox)]
  O --> S[Publisher]
  S -->|stable key and bytes| A[Relay API]
  A -->|commit before 202| D[(Relay DB<br/>events, deliveries, attempts)]
  D -->|claim and fence| W[Relay workers]
  W -->|signed POST| M[Merchant receiver]
  M --> R[(Receiver DB<br/>receipts and effects)]
  R -->|commit before 2xx| M
  W -->|record observation| D
```

**What can repeat?** A worker can die after the receiver commits. Relay records an unknown outcome when the lease is reclaimed and can send the same event ID again. The [merchant example](docs/receiver.adoc) deduplicates each projection locally. A restore can also lose an acceptance and create a new Relay ID on replay. The demo protects each capture with a separate payment identity. Relay alone cannot guarantee exactly-once external effects or strict order.

## Run the short demo

Use an unprivileged Linux account with the Go version in `go.mod`, Make, Python 3.12 with venv (use the matching interpreter name below), PostgreSQL 18 server and client tools, util-linux and iproute2. Put `initdb` and `pg_ctl` on PATH. The isolated commands require user and network namespaces. Run from the repository root.

```sh
python3.12 -m venv .dev/demo-env
.dev/demo-env/bin/pip install -r demo/requirements.txt
make demo DEMO_PYTHON=.dev/demo-env/bin/python
```

Watch one merchant acknowledge while another returns 429. The recovering merchant commits but disconnects before replying. The worker retries, and the final comparison should show two acknowledgements, four HTTP receipts, two effects and zero discrepancies. The command creates and removes its own PostgreSQL cluster.

## Operate and measure

| Goal | Starting point |
| --- | --- |
| Run a restricted TLS service, diagnose a stalled worker or restore a dump | [Private deployment and incident runbook](docs/runbooks/private.adoc) |
| Exercise the compatible upgrade and both restore cases | `make recovery DEMO_PYTHON=.dev/demo-env/bin/python` with full Git history, GnuPG, OpenSSL and curl |
| Check the 38 recorded load runs | `python3 benchmarks/report.py` and the [performance study](benchmarks/README.adoc) |
| Repeat the study | `make study DEMO_PYTHON=.dev/demo-env/bin/python` |
| Review the recovery assumptions and performance criteria | [V6 upgrade and restore decisions](docs/adr/operation.adoc) and [V7 measurement plan](benchmarks/protocol.adoc) |

In the [synthetic study](benchmarks/README.adoc), Relay accepted 22,908 of 25,740 submissions and refused 2,832 due to quotas. Some events had multiple targets, so accepted events generated 23,598 deliveries. At 80 submissions/s for 18 seconds a single four-slot worker had 75 and 73 deliveries unfinished at cutoff. With two workers sharing four slots the same workload had one unfinished in each run. The second process also adds database connections.

The private deployment and all benchmarks share one host. A PostgreSQL restart preserves committed data with durable storage intact. Losing the disk requires a separate backup. The [restore drill](benchmarks/v6-recovery.json) used another cluster on the same disk. Operational costs include PostgreSQL connections, queue scans, retained data, signing-key distribution and backup verification. PostgreSQL provides the durable handoff and scheduler coordination directly. [Architecture decisions](docs/adr/foundation.adoc) cover the tradeoffs. Kafka and Redis are optional and absent from this release.

## Run the payment lab

```sh
docker compose --profile demo run --build --rm payment-lab
```

The disposable Docker lab runs the V1 through V5 regression scenarios on the current schema. It checks lost responses and worker crashes, competes for fleet capacity, rotates and revokes keys, tests cleanup boundaries and sends one merchant's payment to two independent projections. One projection acknowledges while the other exhausts its retries. Redrive repairs the failed projection with the original event ID. The reconciler compares producer, Relay and merchant records and must also detect a deliberately removed effect.

In the [recorded failure run](benchmarks/v1-v2-local.json), all 41 payments were accounted for. One exhausted delivery still had a committed merchant effect.

## Run a local service

On Linux, install the Go version in `go.mod`, Make, OpenSSL, Docker Compose, Python 3.9+ and curl. Initialize the development database and apply the schema.

```sh
scripts/dev-init
docker compose up -d --wait postgres
make build
bin/relay migrate
```

This local development path uses a shared database owner. For an existing database, follow the [upgrade instructions](docs/runbooks/private.adoc) or stop older roles before migration. Schema 6 adds the eligibility timestamp. If crossing schema 4, allow space for a copy of retained payloads.

Create a project and signing key for the [local receiver](demo/fixture.py). Run these commands and the subscription example below in the same shell.

```sh
umask 077
export RELAY_SIGNING_ROOT="$PWD/.dev/signing"
export RELAY_FIXTURE_PEERS=127.0.0.1:18090
project=$(bin/relay operator project)
recipient=$(bin/relay operator recipient "$project")
key=$(python3 -c 'import uuid; print(uuid.uuid4())')
mkdir -p "$RELAY_SIGNING_ROOT/$project"
export DEMO_SIGNING_FILE="$RELAY_SIGNING_ROOT/$project/$key"
openssl rand -base64 32 > "$DEMO_SIGNING_FILE"
endpoint=$(bin/relay operator endpoint "$project" "$recipient" "$key" http://127.0.0.1:18090/hook)
bin/relay operator issue "$project" > .dev/token
python3 demo/fixture.py & receiver=$!
bin/relay api & api=$!
bin/relay worker & worker=$!
curl --retry 4 --retry-connrefused -fsS http://127.0.0.1:8080/readyz
```

The API listens on `127.0.0.1:8080` and the worker on `127.0.0.1:8081`. Both expose `/livez`, `/readyz` and `/metrics`. Use matching `RELAY_PROFILE` settings across roles and the CLI. After the examples, stop the processes with `kill "$api" "$worker" "$receiver"`.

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
| [Delivery contract](docs/contract.adoc) and [incident runbook](docs/runbooks/private.adoc) | Admission, signing, retries and diagnostics |
| [V3 fleet](docs/adr/fleet.adoc) | Connection budget, lease fencing and [measured isolation costs](benchmarks/v3-local.jsonl) |
| [V4 operator lifecycle](docs/adr/lifecycle.adoc) | Key rotation, revocation, redrive and cleanup |
| [V5 routing](docs/adr/routing.adoc) | Subscription snapshots, target limits and [fan-out measurements](benchmarks/v5-local.jsonl) |

## Development checks

| Command | What it verifies |
| --- | --- |
| `make check` | Go formatting, static analysis, race-enabled tests and compilation |
| `make smoke` | Docker Compose schema readiness and recovery across a PostgreSQL restart |
| `make vuln` | Go vulnerability findings for the selected toolchain and dependencies |

For the native lab, use the environment from the short demo.

```sh
make lab DEMO_PYTHON=.dev/demo-env/bin/python
.dev/demo-env/bin/python tests/scenarios/lab.py compare
```

The last command compares bounded due-order, capped and fair scheduling at four total worker slots. It uses the failure-lab binary. Production builds expose only the coordinated scheduler.
