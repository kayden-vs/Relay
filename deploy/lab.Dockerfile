FROM golang:1.27.5-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/relay ./cmd/relay
COPY migrations ./migrations
RUN CGO_ENABLED=0 go build -tags failurelab -o /relay-lab ./cmd/relay && \
    CGO_ENABLED=0 go test -c -o /relay-tests ./cmd/relay

FROM postgres:18.7-bookworm@sha256:e742a2668255221388004f3a42b6150a2103f5054ab3a4a93ae9e4f01e551c35
RUN apt-get update && apt-get install -y --no-install-recommends python3-venv && rm -rf /var/lib/apt/lists/*
WORKDIR /lab
COPY demo/requirements.txt demo/
RUN python3 -m venv /venv && /venv/bin/pip install --no-cache-dir -r demo/requirements.txt
COPY --from=build /relay-lab /relay-tests ./bin/
COPY demo/*.py demo/
COPY tests/scenarios/*.py tests/scenarios/
USER postgres
ENTRYPOINT ["/venv/bin/python", "tests/scenarios/lab.py"]
