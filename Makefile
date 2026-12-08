.PHONY: build check vuln smoke

build:
	go build -o bin/relay ./cmd/relay

check:
	test -z "$$(gofmt -l cmd migrations)"
	go vet ./...
	go test -race ./...
	$(MAKE) build

vuln:
	go run golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./...

smoke: build
	scripts/smoke
