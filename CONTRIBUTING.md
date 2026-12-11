# Contributing

Use the Go version in go.mod. Run `go test ./...` for an initial check, then run `make verify` for formatting, static analysis, race tests, builds and module verification. For a change to a persistence, consensus or RPC boundary, run the relevant fuzz, simulation and process tests listed in the README. Extend the invariant mapping when a failure mode changes. Preserve earlier storage and wire fixtures and add a regression that fails on the previous implementation.

Include the simulated seed, scenario, command and platform when reporting a failure. Network experiments should state which voters could communicate and whether the response reached the producer. Remove credentials, payloads and operator paths from attachments. See SECURITY.md for sensitive reports. Never attach a snapshot or voter data directory to a public issue.
