.PHONY: verify fmt build smoke

fmt:
	go fmt ./...

build:
	go build ./...

smoke:
	go build -o bin/logmantle ./cmd/logmantle
	bin/logmantle version
	bin/logmantle config validate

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

coverage:
	go test -coverpkg=./... -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

.PHONY: simulation

simulation:
	go build -o bin/logmantle ./cmd/logmantle
	bin/logmantle sim --scenario all --seed 42
