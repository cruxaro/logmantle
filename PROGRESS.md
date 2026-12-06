# Progress and verification

The workspace was empty and Git was initialized on main. Development platform is Darwin arm64 with Go 1.27.4 and Git 2.54.0.

Context7 MCP is unavailable in this session and its public endpoint returned HTTP 429. Pinned Go package documentation and module source are the available API references.

The authenticated GitHub CLI identifies orivstelq. The initially absent repository was created as private and M0 was pushed to main. GitHub verified PRIVATE visibility.

## Checkpoints

Record each verified checkpoint by subject and capture its hash at the next checkpoint. A commit cannot include its own hash.

### M0. PASS

`GOMODCACHE=/tmp/logmantle-mod GOCACHE=/tmp/logmantle-build make verify smoke` exited 0 on Darwin arm64. Formatting, vet, tests, race detector, package builds, module verification and diff checks passed. The built CLI reported `logmantle v0.1.0-dev` and accepted `logmantle.toml`. Automated tests covered malformed, duplicate, missing, out-of-range and unknown fields, the exact size boundary, oversized input and a read error. `git diff --cached --check` exited 0. The committed module pins Cobra v1.10.1 and go-toml/v2 v2.2.4. Commit 38626044b46df8fe10612d452f0dafdd7b00b4f0. [Hosted Linux verification passed](https://github.com/orivstelq/logmantle/actions/runs/47694920757).

### M1. PASS

Raft v3.6.0 entry and HardState structures back the authoritative version 1 format. The committed transitive protobuf versions are gogo v1.3.2, golang v1.5.4 and google v1.33.0. Tests exercise the native filesystem, short and interrupted writes, file and directory barriers, manifest replacement, suffix changes, fail-closed corruption and recovery boundaries.

- `GOMODCACHE=/tmp/logmantle-mod GOCACHE=/tmp/logmantle-build make verify smoke coverage` exited 0. Full vet, tests, race detector, builds, dependency checks and CLI checks passed. Coverage across packages was 87.1%.
- `GOMODCACHE=/tmp/logmantle-mod GOCACHE=/tmp/logmantle-build make FUZZ_TIME=12s fuzz` exited 0 in the verification run. FuzzDecodeRecord ran with two workers for 12 seconds and reported 330,571 executions.
- `GOMODCACHE=/tmp/logmantle-mod GOCACHE=/tmp/logmantle-build go test -count=1 -json ./...` exited 0 with 14 top-level tests or fuzz seed checks and 59 subtests, including 24 crash-publication cases.
- `git diff --cached --check` exited 0. Commit b38abe4e73ad292d6dc8507b613904a3b22ec770. [Hosted Linux verification passed](https://github.com/orivstelq/logmantle/actions/runs/47695842910).

### M2. PASS locally

Integrated etcd RawNode v3.6.0, retained google.golang.org/protobuf v1.33.0 for canonical append commands and verified the three-voter bootstrap, Ready ordering and replay. Tests cover message durability, stale leadership, quorum loss, suffix replacement, ReadIndex correlation, application barriers and bounded cancellation.

- `GOMODCACHE=/tmp/logmantle-mod GOCACHE=/tmp/logmantle-build make verify smoke FUZZ_TIME=10s fuzz coverage` exited 0 on Darwin arm64. Full test and race suites, vet, builds, module verification, CLI and diff checks passed. Combined coverage was 85.6%.
- FuzzDecodeRecord executed 277,077 cases and FuzzDecodeAppend executed 268,637 cases, each with two workers for 10 seconds.
- `GOMODCACHE=/tmp/logmantle-mod GOCACHE=/tmp/logmantle-build go test -count=1 -json ./...` exited 0 with 23 top-level tests or fuzz seed checks and 64 subtests.
- `git diff --cached --check` exited 0. Hosted verification for this milestone is tracked separately.
