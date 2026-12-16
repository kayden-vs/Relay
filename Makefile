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

.PHONY: lab
DEMO_PYTHON ?= python3
lab:
	go test -c -o bin/relay-tests ./cmd/relay
	go build -tags failurelab -o bin/relay-lab ./cmd/relay
	$(DEMO_PYTHON) tests/scenarios/lab.py

.PHONY: recovery
recovery: build
	scripts/build-bridge
	scripts/isolated $(DEMO_PYTHON) tests/scenarios/recovery.py

.PHONY: study
STUDY_OUTPUT ?= .dev/study-$(shell date -u +%Y%m%dT%H%M%S)
study:
	go build -tags failurelab -o bin/relay-lab ./cmd/relay
	scripts/isolated $(DEMO_PYTHON) tests/scenarios/study.py --output $(STUDY_OUTPUT) $(STUDY_ARGS)

.PHONY: demo
demo: build
	scripts/isolated $(DEMO_PYTHON) tests/scenarios/walkthrough.py

.PHONY: profile
PROFILE_OUTPUT ?= .dev/profile-$(shell date -u +%Y%m%dT%H%M%S)
profile:
	go test -c -o bin/relay-tests ./cmd/relay
	go build -tags failurelab -o bin/relay-lab ./cmd/relay
	scripts/isolated $(DEMO_PYTHON) tests/scenarios/profile_worker.py $(PROFILE_OUTPUT)
	@echo "Query plan and Go profiles in $(PROFILE_OUTPUT)"
