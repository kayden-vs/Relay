# Relay

Relay is a self-hostable outbound webhook delivery engine in development. V0 provides a local Go API process, worker process and explicit PostgreSQL migration. Both processes serve health probes. Publishing an event, dispatching HTTP requests and inspecting deliveries are V1 work. The intended audience is operators running approved integrations in a controlled environment.

## Run the foundation

From the repository root on Linux or WSL, use Go 1.27.4, Docker with Compose v2 or later, Make, Bash, curl and OpenSSL. On WSL enable Docker Desktop integration for the distro. Choose unused ports before starting.

```sh
scripts/dev-init
docker compose up -d --wait
make build
bin/relay migrate
bin/relay api
```

In a second terminal run `bin/relay worker`. In a third terminal check both roles.

```sh
curl -i http://127.0.0.1:8080/livez
curl -i http://127.0.0.1:8080/readyz
curl -i http://127.0.0.1:8081/readyz
```

Liveness returns 200 when the process answers. Readiness returns 200 when the process can query the expected migration version and find the projects table. A 503 points to the database connection, credentials or schema. Inspect `docker compose ps` and run `bin/relay migrate` for an empty database. The same binary can be started before migration. It recovers readiness on the next successful probe.

## Local configuration and shutdown

| Setting | Default | Used by |
| --- | --- | --- |
| RELAY_LISTEN_ADDR | 127.0.0.1:8080 for API, 127.0.0.1:8081 for worker | Each role accepts a loopback IP and nonzero port |
| RELAY_DB_PORT | 55432 | Compose and all Go commands, export the same value in each terminal |
| RELAY_DB_PASSWORD_FILE | .dev/postgres-password | Compose and Go, use an absolute path for overrides |

The database and local development user are both named `relay`. The loopback connection uses plaintext transport. Run `scripts/dev-init` once to generate a random password. Re-running it preserves that password. Keep the file with its volume. PostgreSQL reads it to set the password when initializing an empty volume. Replacing the file alone breaks authentication.

Stop each Go process with Ctrl-C, then run `docker compose down`. The named volume survives. For an intentional **reset of this disposable development database**, from this checkout run `docker compose -p relay-dev down --volumes`. That erases the relay-dev database. Start Compose again and migrate to recreate it. Live development volumes are disposable and have no backup policy beyond recreation. Deployment requires a tested backup and restore procedure at V6.

## Verify

Run `make check` for formatting, vet, race tests and compilation. Run `make smoke` for two running processes and a disposable PostgreSQL database before and after migration, during an outage and after recovery. It reserves ports 55439, 18080 and 18081, then removes its own Compose volume. Run `make vuln` to check reachable Go vulnerabilities against the current Go vulnerability database.

Read the [delivery contract and glossary](docs/contract.adoc), [threat model](docs/threat-model.adoc), [design decisions](docs/adr/foundation.adoc) and [API outline](api/openapi.yaml) for the agreed V1 behavior and its limits.
