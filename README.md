# Relay

Relay accepts a webhook for one operator-approved destination, commits its delivery in PostgreSQL, and signs and retries it in a separate worker. A synthetic payment lab exercises lost responses, duplicate delivery and receiver-side deduplication.

## Run the checks

On Linux, install Go from go.mod, PostgreSQL 18 client/server tools (including initdb and pg_ctl on PATH), Python 3.11+ and a Python virtual environment. Run as a regular user. Each lab stage starts and removes a private password-authenticated PostgreSQL cluster on loopback.

```sh
python3 -m venv .dev/demo-env
.dev/demo-env/bin/pip install -r demo/requirements.txt
make check
make lab DEMO_PYTHON=.dev/demo-env/bin/python
```

For a persistent local database use `scripts/dev-init`, `docker compose up -d --wait`, `make build`, then `bin/relay migrate`. Start `bin/relay api` and `bin/relay worker` separately. The API listens on 127.0.0.1:8080 and the worker on 127.0.0.1:8081. Both serve /livez, /readyz and /metrics. See [V1](docs/stages/V1.md) for provisioning and [V2](docs/stages/V2.md) for simulator commands, failure evidence and tracing.

With Docker Compose, `docker compose --profile demo run --build --rm payment-lab` runs the same synthetic scenarios in a container with loopback-only networking.
