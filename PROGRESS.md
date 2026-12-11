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

### M2. PASS

Integrated etcd RawNode v3.6.0, retained google.golang.org/protobuf v1.33.0 for canonical append commands and verified the three-voter bootstrap, Ready ordering and replay. Tests cover message durability, stale leadership, quorum loss, suffix replacement, ReadIndex correlation, application barriers and bounded cancellation.

- `GOMODCACHE=/tmp/logmantle-mod GOCACHE=/tmp/logmantle-build make verify smoke FUZZ_TIME=10s fuzz coverage` exited 0 on Darwin arm64. Full test and race suites, vet, builds, module verification, CLI and diff checks passed. Combined coverage was 85.6%.
- FuzzDecodeRecord executed 277,077 cases and FuzzDecodeAppend executed 268,637 cases, each with two workers for 10 seconds.
- `GOMODCACHE=/tmp/logmantle-mod GOCACHE=/tmp/logmantle-build go test -count=1 -json ./...` exited 0 with 23 top-level tests or fuzz seed checks and 64 subtests.
- `git diff --cached --check` exited 0. Commit 555eda95fc0574f967c89545c1a4b77e258c0136. [Hosted Linux verification passed](https://github.com/orivstelq/logmantle/actions/runs/47696671227).

### M3. PASS

Implemented the 18 deterministic scenarios, durable transition checks, replay traces, CLI failure diagnostics and a Porcupine v1.0.3 append/read model. Fixed regression seeds are 0, 1, 42 and 0x6c6f676d616e746c. The generated corpus uses PCG inputs 20261206 and 37001 and 64 generated seeds. Automatic randomized follower election timing is outside deterministic simulation coverage.

- `GOMODCACHE=/tmp/logmantle-mod GOCACHE=/tmp/logmantle-build make verify smoke FUZZ_TIME=20s fuzz coverage simulation` exited 0 on Darwin arm64. Formatting, vet, unit and integration tests, race detection, package builds, dependency verification and diff checks passed. Combined coverage was 87.1%.
- FuzzDecodeRecord executed 549,807 cases and FuzzDecodeAppend executed 529,333 cases, each with two workers for 20 seconds.
- `GOMODCACHE=/tmp/logmantle-mod GOCACHE=/tmp/logmantle-build go test -count=1 -json ./...` exited 0 with 30 top-level tests or fuzz seed checks and 233 subtests.
- `GOMODCACHE=/tmp/logmantle-mod GOCACHE=/tmp/logmantle-build go test -count=10 -run 'Test(RegressionScenarios|GeneratedSeeds|NormalizedReplay)$' ./internal/sim` exited 0. Each repetition exercised 72 fixed-seed cases, 64 generated-seed cases and 18 pairs of identical-input replays.
- `bin/logmantle sim --scenario all --seed 42 --json` exited 0 twice in independent processes. The 18 JSON reports were byte-identical with SHA-256 `3cdf6517da952ab3205dd31be092caea100ab849d949dc8f38ac0efc441d8968`.
- `bin/logmantle sim --scenario healthy --seed 42 --max-steps 4 --json` exited 1 as expected. The report included INV-09, node states, logical time and a reproduction command.
- Porcupine accepted scenario histories and rejected six deliberately illegal histories. The checker classified the two deliberate checker-bound cases as inconclusive.
- `git diff --cached --check` exited 0. Commit c40bd42e2bf7395422a939ce53e2efa4b964fe4e. [Hosted Linux verification passed](https://github.com/orivstelq/logmantle/actions/runs/47697711066).

### Independent review checkpoint

M0 through M3 passed on local Darwin arm64 and in hosted Linux verification. The private remote uses main. The M3 hosted run completed the bounded test, race, fuzz, coverage and CLI simulation suite. GitHub reported that the checkout and setup-go actions declare Node.js 20 and ran them on Node.js 24. The verification job passed.

The review baseline is the M3 implementation commit recorded above, followed by this documentation checkpoint. M4 through M8 remain deferred. No milestone gate is blocked.

## Batch 2

Local main, remote main and hosted run 47697981201 were verified at baseline 498f8174769f9ef256b4be596cffaaa9e0143e93 before editing. GitHub verified the repository is private. Context7 MCP was unavailable. The pinned package documentation and module source were used for gRPC and Raft behavior.

### M4. PASS

Implemented TLS 1.3 peer authentication, bounded gRPC framing and queues, single-owner node hosting, exclusive directory locks, explicit initialization and conservative mutation capacity admission. Pinned gRPC-Go v1.85.0, protobuf v1.36.12, protoc 36.2, protoc-gen-go v1.36.12 and protoc-gen-go-grpc v1.6.2. Protobuf runtime was upgraded to the version used by the generated bindings. Raft remained at v3.6.0.

With GOMODCACHE=/tmp/logmantle-mod, GOCACHE=/tmp/logmantle-build and LOGMANTLE_PROTOC=/tmp/logmantle-batch2-tools/bin/protoc, the following exited 0:

- `go test -count=3 -run 'Test(Network|Process|AuthenticatedPeer|OutboundBackpressure|MissingStorage)' ./internal/nodehost ./internal/peer ./cmd/logmantle` repeated the socket and process suite three times.
- `make verify smoke fuzz coverage simulation protocol-check integration` passed vet, races, builds, module verification, all 18 original simulation scenarios and reproducible binding generation. Coverage was 85.9%. Both fuzz targets ran for five seconds, with 147,410 record and 140,590 append executions.
- `go test -count=1 -json ./...` passed 37 top-level tests or seed checks and 244 subtests.
- `git diff --cached --check` found no issues.

Local networking tests required the loopback capability outside the default workspace sandbox. Commit 2ba648233745056ed35b09d904a0050b67882694. [Hosted Linux verification passed](https://github.com/orivstelq/logmantle/actions/runs/47699621285).

### M5. PASS

Implemented mutually authenticated stream operations, principal-scoped producer and checkpoint namespaces, bounded fetches, legacy command replay and version 1 stream mutations. The fixture was produced with the verified baseline libraries and reopened with the original binary event bytes and offsets. The 18 original scenarios and the stream-mutations scenario passed.

With GOMODCACHE=/tmp/logmantle-mod, GOCACHE=/tmp/logmantle-build and LOGMANTLE_PROTOC=/tmp/logmantle-batch2-tools/bin/protoc:

- `go test -count=3 -run 'TestNetworkStreamOperations|TestNetworkClientTrustIsolation' ./internal/nodehost` exited 0. The suite tested real gRPC failover, retries, binary fetches, checkpoint recovery, quorum loss and trust separation.
- `make verify smoke fuzz coverage simulation protocol-check integration` exited 0. All suites and races passed, total statement coverage was 80.3% and the 19 scenarios passed at seed 42. Each fuzz target ran for five seconds. The decoder execution counts were 152,584 record, 71,401 legacy append and 79,402 mutation.
- `go test -count=1 -json ./...` exited 0 with 44 top-level tests or seed checks and 252 subtests. The fixture test was rerun with `go test -count=1 -run '^TestBaselineFixtureRecoveryAndCompatibleExtension$' ./internal/consensus` and exited 0.
- `git diff --cached --check` found no issues. Commit 35d26a6e66f368f8eb605be782dc788f0f686430. [Hosted Linux verification passed](https://github.com/orivstelq/logmantle/actions/runs/47700640413).

### M6. PASS

Added the operator status command, loopback health, quorum readiness and Prometheus endpoints, structured logs, bounded shutdown and complete three-node configuration examples. Metrics use atomic status snapshots and record real filesystem Sync durations. The final runtime still reports v0.1.0-dev. The Prometheus Go client is pinned at v1.25.0.

With GOMODCACHE=/tmp/logmantle-mod, GOCACHE=/tmp/logmantle-build and LOGMANTLE_PROTOC=/tmp/logmantle-batch2-tools/bin/protoc:

- `make verify smoke FUZZ_TIME=20s fuzz coverage simulation protocol-check integration security` exited 0 on Darwin arm64. Vet, full tests and races, builds, dependency verification, example configuration validation, generated code comparison and security audit passed. Coverage was 81.5%.
- FuzzDecodeRecord executed 642,508 cases and FuzzDecodeAppend executed 296,541 cases, each with two workers for 20 seconds. FuzzDecodeMutation executed 73,090 cases with a 20-second budget and reported completion at 21 seconds.
- `go test -count=1 -json ./...` exited 0 with 46 top-level tests or seed checks and 252 subtests.
- `go test -count=10 -run 'Test(Network|Process|AuthenticatedPeer|OutboundBackpressure|MissingStorage)' ./internal/nodehost ./internal/peer ./cmd/logmantle` exited 0 after ten repetitions. The process suite checked TLS appends and fetches, leader termination, follower restart, quorum loss, duplicate retries, checkpoint recovery, metrics and pending operation shutdown.
- The first full race run failed because a test inspected follower health before the third process had opened its listener. The test now waits for all three listeners. `go test -race -count=3 -run '^TestProcessStreamLifecycleAndMetrics$' ./cmd/logmantle` and the repeated full race suite exited 0.
- `go test -count=10 -run 'Test(RegressionScenarios|GeneratedSeeds|NormalizedReplay)$' ./internal/sim` exited 0. Each repetition covered 76 fixed-seed cases, 64 generated-seed cases and 19 replay pairs. Porcupine rejected the six original and four added illegal histories. Bound tests treated inconclusive results as failures of verification.
- Govulncheck v1.10.0 initially identified two module-level x/net advisories that were unreachable from the executable. The dependency was updated to v0.62.0, the fixed version for GO-2026-6860 and GO-2026-6866. The related x/sys and x/text dependencies advanced to v0.49.0 and v0.43.0. `make security` exited 0 and reported no vulnerabilities in the final scan.
- `git diff --cached --check` found no issues. Commit 947d2cfd7fb0fafd3a3aa5935a88eb00369e1f2c. [Hosted Linux verification passed](https://github.com/orivstelq/logmantle/actions/runs/47701886049).

### Batch 2 independent review checkpoint

M4 through M6 passed locally on Darwin arm64 using Go 1.27.4 and in hosted Linux amd64 verification. GitHub verified the private remote and its main default branch. The M6 implementation commit is the review baseline, followed by this evidence-only checkpoint.

Two independent executions of `bin/logmantle sim --scenario all --seed 42 --json` exited 0 and produced identical reports for 19 scenarios. The JSON SHA-256 was `741f17e6a4d106852751726082f582141d73d35f9d61757b589ea7df178c2367`. The tracked-file check found no credential-pattern matches or generated executables. The two tracked storage data files are the intentional M3 compatibility fixture.

The repository is ready for independent review before M7. M7 and M8 remain deferred.

## Final engineering batch

Local and remote main matched fab6af27c7fccf97e2703cf33238497afd2bc235 before editing. GitHub verified the repository is private and confirmed [baseline run 47702492167](https://github.com/orivstelq/logmantle/actions/runs/47702492167) succeeded for that SHA. Context7 MCP was unavailable. Docker behavior was checked against the official documentation and image manifests.

### M7. PASS

Prepared the pinned image, three-voter Compose project, development CAs and leaf credentials, scoped initialization and reset, executable acceptance checks, and bounded hosted Linux Docker job. Docker image manifests were checked for Linux amd64 and arm64.

Darwin arm64 diagnostics: Docker Desktop started engine 29.9.3 (Linux aarch64) and Compose v5.7.0. `docker build --tag logmantle-demo-m7-check:local .` failed with a read-only Desktop overlay snapshot while preparing the pinned Go image. `make demo-verify DEMO_STATE=.logmantle-demo-m7-first` failed because Docker information stopped responding. The host reported roughly 500 MiB available. Existing Docker resources and caches were left intact. The Compose file passed offline config validation.

`make verify smoke simulation protocol-check integration security` exited 0 on Darwin arm64 with GOMODCACHE=/tmp/logmantle-mod, GOCACHE=/tmp/logmantle-build and LOGMANTLE_PROTOC=/tmp/logmantle-batch2-tools/bin/protoc. `go test ./tools/demo` exited 0. Commit 7de19d07a84dcf55b04efea998a39c211d68f682 passed [hosted native and Compose verification](https://github.com/orivstelq/logmantle/actions/runs/47704736450). Hosted `make demo-verify DEMO_STATE=.logmantle-demo-ci` built and inspected the Linux amd64 image as UID 10001, brought up three authenticated voters and verified offsets 1 through 5. Graceful failover reached readiness in 1.690 seconds and abrupt failover in 1.738 seconds in that run. The isolated voter's append outcome was unknown and fetch failed. The exact retry after restoration returned offset 5 as a duplicate. Checkpoint 2, persistent container recreation, certificate and ownership rejection, missing-storage rejection and cleanup all passed. Local Linux arm64 container execution remains unverified.

### M8. PASS

Froze the release scope without new product operations. The candidate build stamps v0.1.0-rc.1, uses Go 1.27.4 with a pinned architecture baseline, and packages the executable, license, usage guide and identity-only configuration. Source builds retain the development version. The peer frame decoder gained its own size check and a fuzz target. INVARIANTS.md maps the release review to the implementation and regression checks.

The Darwin arm64 verification used GOMODCACHE=/tmp/logmantle-mod, GOCACHE=/tmp/logmantle-build and LOGMANTLE_PROTOC=/tmp/logmantle-batch2-tools/bin/protoc:

- `make verify smoke FUZZ_TIME=30s fuzz coverage simulation protocol-check integration security release-audit` exited 0. It verified formatting, vet, full tests and races, builds, dependencies, CLI examples, generated protocol reproducibility, integration and security. Total statement coverage was 63.4% including the new benchmark and release tools.
- `go test -count=1 -json ./...` exited 0 with 49 top-level tests or fuzz seed checks and 255 subtests across eight test packages. The separate uncached `go test -race -count=1 ./...` exited 0 across all eight test packages.
- Record, legacy append, stream mutation and peer framing fuzzers executed 902,085, 443,952, 357,659 and 233,101 cases respectively. Each used two workers and a 30-second budget. The last two reported completion at 31 seconds. All exited 0.
- `go test -count=10 -run 'Test(Network|Process|AuthenticatedPeer|OutboundBackpressure|MissingStorage)' ./internal/nodehost ./internal/peer ./cmd/logmantle` exited 0 without failures. Package timings were 58.393, 3.736 and 34.706 seconds.
- `go test -count=10 -run 'Test(RegressionScenarios|GeneratedSeeds|NormalizedReplay|HistoryModel|StreamHistory)' ./internal/sim` exited 0. Each repetition exercised 76 fixed-seed cases, 64 generated-seed cases and 19 replay pairs. Porcupine accepted the valid histories and rejected ten deliberately illegal histories. Deliberate checker-bound cases were inconclusive as expected. Two independent candidate invocations of `logmantle sim --scenario all --seed 42 --json` exited 0 and produced the same 357,156 bytes with SHA-256 `741f17e6a4d106852751726082f582141d73d35f9d61757b589ea7df178c2367`.
- `make security` ran govulncheck v1.10.0 on December 6, 2026. It scanned the application, 19 dependency modules and the Go 1.27.4 standard library and reported no vulnerabilities. `go mod verify` passed. `make release-audit` found zero credential candidates in 234 reachable or staged blobs after staging.
- `make release-candidate TARGET=darwin/arm64` and `make release-candidate TARGET=linux/amd64` built byte-identical archives across repeated builds. `make release-verify` for both targets exited 0. Darwin passed native execution and Linux passed local archive and executable metadata checks. The archives are listed below.
- `go build -o bin/logmantle-benchmark ./tools/benchmark` built the harness. Running `bin/logmantle-benchmark -binary <extracted Darwin candidate>/logmantle -storage 'APFS, native disposable directories on the internal system volume'` exited 0 with 4,320 operation and storage samples plus six measured failovers. The run recorded zero errors and ambiguous outcomes. [Methodology and measured results](docs/BENCHMARKS.md) include the raw results file.

| Archive | Bytes | SHA-256 |
| --- | ---: | --- |
| logmantle-v0.1.0-rc.1-darwin-arm64.tar.gz | 6,436,368 | `a3a81f9cb133d9e9e0d44c9b8310489e393d443599ea25c247dcb7965593530b` |
| logmantle-v0.1.0-rc.1-linux-amd64.tar.gz | 6,823,515 | `bdf7748cb739d3ffa9ff33285d8c62aa81e0d48609d8b981389835b17d702f6a` |

The M8 implementation commit `d48852ab1f472cab3a7e54cb2f6eb0826ba737f7` passed all three [hosted verification jobs](https://github.com/orivstelq/logmantle/actions/runs/47706559005).

- The [Linux regression job](https://github.com/orivstelq/logmantle/actions/runs/47706559005/job/146262319180) ran `make verify smoke fuzz coverage simulation protocol-check integration security` and `git diff --exit-code`. Both exited 0. The full race detector passed, coverage was 63.4%, and the vulnerability scan found no vulnerabilities. Record, legacy append, stream mutation and peer framing fuzzers ran 114,699, 43,403, 31,769 and 45,158 cases respectively with five-second budgets. The stream mutation target reported completion at six seconds.
- The [Compose job](https://github.com/orivstelq/logmantle/actions/runs/47706559005/job/146262319235) ran `make demo-verify DEMO_STATE=.logmantle-demo-ci` and exited 0. The Linux amd64 image reported v0.1.0-rc.1 and ran as UID and GID 10001. The pristine image filesystem passed the private-key, configuration and voter-state audit. Three authenticated voters elected a leader. Graceful shutdown exited 0 and reached readiness on the replacement leader in 1.536 seconds. SIGKILL exited 137 and reached readiness in 1.406 seconds. The isolated voter returned an ambiguous append and rejected fetch. After restoration, retrying sequence 5 returned offset 5 as a duplicate. All five payloads and offsets, checkpoint 2 and all-voter convergence were verified. Missing storage, duplicate process ownership and a peer credential at the stream listener were rejected. Project containers, network and volumes were removed. This test exercised process termination. Modeled power loss remains in the deterministic suite.
- The [candidate job](https://github.com/orivstelq/logmantle/actions/runs/47706559005/job/146262318927) ran `make release-audit release-candidate release-verify` and exited 0. Its Git audit found zero candidates across 234 reachable or staged blobs. The Linux archive passed native extracted version, configuration and simulation checks. `gh run download 47706559005 --repo orivstelq/logmantle --name logmantle-v0.1.0-rc.1-linux-amd64` downloaded the private archive and checksum. `cmp` matched both files against the independent Darwin-hosted build, and `make release-verify TARGET=linux/amd64` confirmed the downloaded archive. Both local checksum sidecars passed `shasum -a 256 -c`.

The verified archive targets are Darwin arm64 and Linux amd64. Docker execution passed on hosted Linux amd64. The local Docker Desktop storage failure prevented Linux arm64 container validation. There is no verified Linux arm64 archive. The candidate is ready for independent release review.

## v0.1.0 release verification

The release starts from the independently verified v0.1.0-rc.1 checkpoint at `e6f6083c0a58ef570acaaf25ce014ece44497407`. Version promotion changes the executable label, packaging, CI artifact paths and release documentation. The candidate archive checksums still match the M8 evidence. Candidate benchmark measurements retain their original version.

- `make verify smoke FUZZ_TIME=30s fuzz coverage simulation protocol-check integration security release-audit` passed on Darwin arm64 with Go 1.27.4. Coverage was 63.4%. The record, legacy append, stream mutation and peer framing fuzz targets executed 898,230, 432,635, 447,498 and 404,290 cases respectively. All 19 simulation scenarios passed at seed 42.
- `go test -count=1 -json ./...` passed 49 top-level tests or seed checks and 255 subtests across eight test packages. `go test -race -count=1 ./...` passed.
- `make release-build release-verify` for `TARGET=darwin/arm64` and `TARGET=linux/amd64` produced the following archives. Rebuilding in a separate output directory produced identical archives and checksum sidecars. Both archives contained only the executable, license, usage guide and identity-only configuration. The extracted Darwin executable reported v0.1.0 and passed configuration and simulation checks. The Linux archive passed local architecture and packaging checks. Its native execution is part of the hosted archive job.

| Archive | Bytes | SHA-256 |
| --- | ---: | --- |
| logmantle-v0.1.0-darwin-arm64.tar.gz | 6,436,767 | `2443bff5f8bacbf5c9c1f2be346e1f246c2364f6cef54353ffb549073b26eeaf` |
| logmantle-v0.1.0-linux-amd64.tar.gz | 6,824,046 | `2588e426cc4b39bb9b4c635d4667ae4bb86ec10b29ffd07fff5c7e7e1def8f9a` |

## Offline recovery candidate

The new recovery suite elects a restored group and verifies a binary payload, a consumer checkpoint, the original duplicate receipt and a subsequent append. It checks corruption, rechecksummed invalid commands, concurrent publication, a partial second voter, and refusal to overwrite. The consensus regression reconstructs a legal multi-term suffix of 130 large events and tests ordered application after election. Files, PEM input and operator response validation have targeted regressions. The public Go client and runnable consumer have real three-voter mTLS tests. See INVARIANTS.md for entry points. The Go runtime pin is 1.27.5, with x/net v0.64.0 for GO-2026-7051 and GO-2026-7052. Candidate verification is separate from published v0.1.0 evidence.
