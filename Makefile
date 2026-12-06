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
	go test ./internal/storage -run '^$$' -fuzz '^FuzzDecodeRecord$$' -fuzztime $(FUZZ_TIME) -parallel 2
	go test ./internal/consensus -run '^$$' -fuzz '^FuzzDecodeAppend$$' -fuzztime $(FUZZ_TIME) -parallel 2
	go test ./internal/consensus -run '^$$' -fuzz '^FuzzDecodeMutation$$' -fuzztime $(FUZZ_TIME) -parallel 2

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
