# Logmantle v0.1.0-rc.1

This archive contains the candidate executable, an identity-only TOML example, the Apache-2.0 license and these instructions. The candidate can be reviewed on its named operating system and architecture. Source-built executables report v0.1.0-dev by default.

```sh
./logmantle version
./logmantle config validate --file logmantle.toml
./logmantle sim --scenario healthy --seed 42
```

The identity-only configuration is sufficient for validation. A running voter requires the runtime configuration, TLS certificates, a data directory and two authenticated peers. See the repository operator and Compose guides to generate demonstration credentials and initialize each voter explicitly.

The supported stream operations are append, bounded fetch, commit checkpoint and read checkpoint. Producer retries use the same producer identity, latest successful sequence and payload. Quorum, commitment and application are required for a successful append. Fetch and checkpoint reads require a quorum-confirmed ReadIndex and local application through that index. The log has finite capacity and no retention, compaction or snapshots.
