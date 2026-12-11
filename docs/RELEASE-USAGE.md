# Logmantle v0.2.0

This archive contains the v0.2.0 executable for the named operating system and architecture, an identity-only TOML example, the Apache-2.0 license and these instructions. Verify the archive with its SHA-256 sidecar before extraction. Source builds from the matching revision report the same version.

```sh
./logmantle version
./logmantle config validate --file logmantle.toml
./logmantle sim --scenario healthy --seed 42
```

The identity-only configuration is sufficient for validation. A running voter requires the runtime configuration, TLS certificates, a data directory and two authenticated peers. Use the included node1.toml, node2.toml, node3.toml and CONFIGURATION.md to provision the three voters on loopback with your own credentials. Create the data parent directory first. Run node init --file for each configuration once, then start each with node run --file. This archive contains no private keys. The repository operator and Compose guides cover demonstration credential generation. See THIRD_PARTY_NOTICES.txt for dependency licenses.

The supported stream operations are append, bounded fetch, commit checkpoint and read checkpoint. Producer retries use the same producer identity, latest successful sequence and payload. Quorum, commitment and application are required for a successful append. Fetch and checkpoint reads require a quorum-confirmed ReadIndex and local application through that index. The log has finite capacity and no retention, compaction or online snapshots. Use storage backup, verify-backup and restore for offline migration. Restore requires three agreeing stopped source directories at backup time, a new cluster identity, an unused destination and the original image SHA-256. The included RECOVERY.md describes cutover and rollback.
