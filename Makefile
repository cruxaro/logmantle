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
