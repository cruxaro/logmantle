.PHONY: verify fmt build smoke

fmt:
	go fmt ./...

build:
	go build ./...

smoke:
	go build -o bin/logmantle ./cmd/logmantle
	bin/logmantle version
	bin/logmantle config validate
	for cfg in examples/*.toml; do bin/logmantle config validate --file "$$cfg" || exit; done

verify: fmt
	go vet ./...
	go test ./...
	go test -race ./...
	go build ./...
	go mod verify
	git diff --check

.PHONY: fuzz coverage

FUZZ_TIME ?= 5s

fuzz:
	go test ./internal/storage -run '^$$' -fuzz '^FuzzDecodeImage$$' -fuzztime $(FUZZ_TIME) -parallel 2
	go test ./internal/storage -run '^$$' -fuzz '^FuzzDecodeRecord$$' -fuzztime $(FUZZ_TIME) -parallel 2
	go test ./internal/consensus -run '^$$' -fuzz '^FuzzDecodeAppend$$' -fuzztime $(FUZZ_TIME) -parallel 2
	go test ./internal/consensus -run '^$$' -fuzz '^FuzzDecodeMutation$$' -fuzztime $(FUZZ_TIME) -parallel 2
	go test ./internal/peer -run '^$$' -fuzz '^FuzzPeerFraming$$' -fuzztime $(FUZZ_TIME) -parallel 2

coverage:
	go test -coverpkg=./... -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

.PHONY: simulation

simulation:
	go build -o bin/logmantle ./cmd/logmantle
	bin/logmantle sim --scenario all --seed 42

.PHONY: protocol protocol-check integration

protocol:
	sh scripts/protocol.sh generate

protocol-check:
	sh scripts/protocol.sh check

integration:
	go test -count=1 -run 'Test(Network|Process|AuthenticatedPeer|OutboundBackpressure|MissingStorage)' ./internal/nodehost ./internal/peer ./cmd/logmantle

.PHONY: security
security:
	sh scripts/security.sh

DEMO_STATE ?= .logmantle-demo-verify
.PHONY: demo-verify
demo-verify:
	go run ./tools/demo -state "$(DEMO_STATE)" verify

BENCH_STORAGE ?= native temporary directory
DIST ?= dist
TARGET ?= $(shell go env GOOS)/$(shell go env GOARCH)
.PHONY: benchmark release-build release-candidate release-verify release-audit

benchmark:
	go build -o bin/logmantle ./cmd/logmantle
	go run ./tools/benchmark -binary bin/logmantle -storage "$(BENCH_STORAGE)"

release-candidate: release-build

release-build:
	go run ./tools/release -out "$(DIST)" -target "$(TARGET)" build

release-verify:
	go run ./tools/release -out "$(DIST)" -target "$(TARGET)" verify

release-audit:
	python3 scripts/third-party-notices.py --check
	python3 scripts/audit-history.py
