# Logmantle

Logmantle is an experimental Go engine for one replicated event partition. Three fixed Raft voters synchronously publish a segmented log and apply committed commands in order. Separate authenticated gRPC services carry peer traffic and client operations.

## Supported operations

Append binary events with a producer identity and sequence, fetch committed pages by offset, and commit or read consumer checkpoints. The executable also initializes voters, runs nodes, inspects stopped storage, backs up all three stopped voters, restores verified backups under a fresh identity and runs deterministic fault scenarios.

## Requirements

Use Go 1.27.5 for this source revision. Native release targets are Darwin arm64 and Linux amd64. The Compose demonstration requires a local Linux Docker engine and Docker Compose. The Compose verification workflow targets Linux amd64.

## Quick start

Download the archive and SHA-256 sidecar for your platform, verify them with `shasum -a 256 -c <archive>.sha256`, and extract the archive. Run `./logmantle version` and `./logmantle config validate --file logmantle.toml` from the extracted directory. [Published v0.1.0 downloads](https://github.com/orivstelq/logmantle/releases/tag/v0.1.0)

For the v0.2.0 candidate, build and try the simulator from source, run these commands.

```sh
make smoke
bin/logmantle sim --scenario healthy --seed 42
```

The identity-only TOML example validates without network resources. A running node needs explicitly initialized storage, a runtime configuration and TLS material. See the [configuration reference](docs/CONFIGURATION.md) and [operator guide](docs/OPERATIONS.md).

## Three-node demonstration

```sh
make demo-verify DEMO_STATE=.logmantle-demo-verification
```

Use a fresh private state directory. The [Compose guide](docs/COMPOSE.md) covers initialization, leader discovery, persistent restart and scoped reset. The verifier uses authenticated requests and exercises failover, quorum loss, restoration and recovery.

The [offline migration guide](docs/RECOVERY.md) covers backups, installing all three new voters, failure handling, validation and cutover. Use the [Go client](docs/GO-CLIENT.md) to integrate append, fetch and checkpoints into an application.

## Client command examples

Pass `--target IP:port --cluster ID --node VOTER --ca FILE --cert FILE --key FILE` to each stream command. The target voter must match the server certificate. Fetch emits protobuf JSON with base64 payloads.

```text
logmantle append <producer> <sequence> <file|->
logmantle fetch <offset> --max-records 64 --max-bytes 262144
logmantle checkpoint commit <group> <offset>
logmantle checkpoint read <group>
```

## Architecture

The single-owner RawNode loop separates bounded client and peer admission from synchronous durable publication and committed application. Operator snapshots and metrics remain on loopback. [Architecture diagram](docs/architecture.mmd) · [Specification](SPEC.md)

## Correctness model

Append success requires quorum durability, commitment and local application. Fetch and checkpoint reads require a quorum-confirmed ReadIndex and application through its index. A lost response can leave a mutation outcome ambiguous. Retry the latest append with its original principal, producer, sequence and payload. The trust model assumes authenticated voters follow Raft. [Invariants and tests](INVARIANTS.md) · [Threat model](THREAT_MODEL.md)

## Verification

```sh
make verify smoke FUZZ_TIME=30s fuzz coverage simulation protocol-check integration security
make release-audit release-build release-verify
```

Release archives use pinned Go, trimmed paths and normalized archive metadata. The benchmark results measure the release candidate. [Candidate benchmarks](docs/BENCHMARKS.md) · [Verification evidence](PROGRESS.md) · [Release notes](docs/RELEASE-NOTES.md)

## Limitations

Per-node storage is limited to 32 MiB live, 32,768 Raft entries, 512 segments and 1 MiB per segment. Log framing, Raft bookkeeping, rejected commands, duplicate retries and checkpoints consume space. Mutation admission reserves 128 entry indexes, 16 segments and 64 KiB for bookkeeping. Repeated elections can exhaust even that reserve.

The public event payload ceiling is 65,280 bytes. A fetch page can contain at most 128 records and 256 KiB of encoded protobuf. Producer and checkpoint tables each hold at most 1,024 identities without eviction. The owner tracks at most 128 operations. Peer connections are bounded at 16, stream connections at 16 and operator HTTP connections at eight per node.

Copy-on-write appends can rewrite up to one active segment. Suffix replacement can temporarily require up to another 32 MiB. The release excludes dynamic membership, multiple partitions, retention, compaction, online snapshots, automatic corruption repair, Kafka compatibility, distributed transactions, exactly-once delivery, Byzantine fault tolerance, Kubernetes, hosted infrastructure and web dashboards.

## License

[Apache-2.0](LICENSE)
