# Relay

Relay is a self-hostable outbound webhook delivery engine in development. V0 provides a local Go API process, worker process and explicit PostgreSQL migration. Both processes serve health probes. Publishing an event, dispatching HTTP requests and inspecting deliveries are V1 work. The intended audience is operators running approved integrations in a controlled environment.
