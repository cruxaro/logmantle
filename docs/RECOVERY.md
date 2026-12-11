# Move a stopped cluster

Use this procedure for a planned migration or to restore a previously verified offline backup after loss of the original group. A backup needs all three original voter directories at the same committed boundary. Keep the image, its separately recorded SHA-256 and appropriate access controls in your backup system. Only the native Linux and macOS implementations support exclusive publication.

## Take a backup

1. Stop producers and checkpoint writers. Resolve outstanding requests using their original identities and payloads. Record a known offset and payload and a consumer checkpoint for the acceptance check.
2. Wait for a healthy majority and for both followers to catch up. On the leader, check the follower match indexes and zero lag. Compare commit and applied indexes across voters. Zero replication lag by itself cannot prove that every voter has learned the final commit.
3. Stop all voters gracefully. Use original disks on the same trusted host or independently obtained, consistent filesystem copies from the stopped voters. Keep the originals unchanged. Use clean paths on local storage with working file and directory synchronization and advisory locking. Use a private output directory outside all voter directories.

```sh
logmantle storage inspect /srv/logmantle/node-1
logmantle storage backup /private/backups/orders.lms \
  /srv/logmantle/node-1 /srv/logmantle/node-2 /srv/logmantle/node-3
logmantle storage verify-backup /private/backups/orders.lms
```

The JSON receipt gives the source cluster, committed Raft index, event high-water mark and SHA-256 of the entire image. Store that digest separately through a trusted channel. The archive contains all event payloads, producer identities and checkpoints in plaintext. It contains no credentials. Restrict access and encrypt it with your backup system if required.

The command locks all three source directories before inspection. It refuses live or repeated voters, mismatched histories, uncommitted entries, incomplete tails and images without room for an election. If intact voters disagree, restart the original group with writes paused, wait for convergence, stop it and retry. Never edit a manifest or guess the missing vote. A corrupt or lost voter prevents a new backup. Disaster recovery in that case requires an earlier verified image. Its recovery point is the commit in its receipt.

## Install and cut over

```sh
logmantle storage restore /private/backups/orders.lms /srv/recovered-orders \
  --cluster orders-recovered --sha256 "$TRUSTED_IMAGE_SHA256"
logmantle storage inspect /srv/recovered-orders/node-1
```

Choose a cluster ID never used by another group in this environment. Each new directory contains a complete voter log. The installer rewrites only the three static bootstrap contexts, resets the vote and uses the final committed term. It preserves all subsequent entries and their indexes, including no-ops, rejected commands, duplicate producer requests and checkpoints. It verifies every voter and syncs the staging directory before an exclusive rename. It refuses an existing destination, including an empty directory. A longer target identity can exceed the storage ceiling on an almost full source image. Use a shorter new ID if necessary.

1. Assign the three recovered directories to voter IDs 1, 2 and 3 respectively. Copy directories only while stopped. Keep the original group isolated. Issue new peer and stream credentials for the new identity through separate authorities. Preserve the client principal names used for producer receipts and consumer checkpoints. Follow CONFIGURATION.md, included in the native archive and the source repository.
2. Use the new addresses, identity, credential paths and existing restored data directories in the three runtime configurations. Start with `logmantle node run --file node.toml`. Never initialize a restored voter again.
3. Wait until the new leader's loopback /readyz endpoint returns HTTP 200. Leadership can precede the first current-term commit. Then fetch the known event, and read the recorded checkpoint with the original principal. A producer whose reply was lost can retry its latest sequence with identical bytes. Compare offsets and the event high-water mark before admitting new writes.
4. Before the new group receives writes, rollback can restart the isolated original cluster and redirect clients there. After the recovered group receives writes, rollback to the original would discard that history. Quiesce and reconcile before any change in direction. Never run both groups as writers for the same dataset.

## Interrupted operations

A failed write before publication can leave a private sibling named .logmantle-image-* or .logmantle-restore-*. It can contain sensitive data. Never start voters from staging directories. Use a fresh attempt after resolving the cause. Inspect and explicitly authorize removal of unneeded partial outputs under your own retention policy. If the command reports the destination visible with durability unknown, verify it and inspect all voters before deciding whether to reuse it. Never overwrite it on retry.

LMS1 stores one bounded committed prefix, with a version, cluster ID, entry count, length-checked CRC32C frames and a SHA-256 trailer. Each frame is replayed against the supported command schema during validation. A checksum detects corruption. Authenticity depends on the separately trusted digest and source directories. There is no delta chain, network snapshot installation, log truncation or recovery of later acknowledged writes from a stale backup.
