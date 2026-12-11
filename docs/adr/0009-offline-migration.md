# 0009. Recover the committed log into a fresh three-voter group

A copied voter can forget a vote or acknowledged suffix if started as a current member. A single offline directory can also lag successful writes. Require three quiescent, identical committed histories and restore a separate group using a fresh cluster identity. Keep the data-plane snapshot message disabled.

The backup includes every committed entry, including rejected mutations and Raft bookkeeping. Command replay reconstructs producer and checkpoint state, so a retry after migration can return its original receipt. This keeps the segment and wire protocols unchanged. A full image uses bounded space and restores independently of the source disks. Requiring all voters sacrifices the ability to create a new backup after losing one disk. Take and verify backups while the cluster is healthy.

Online truncation would change the mapping between Raft indexes and application offsets, require a durable install transaction for application state and membership, and alter recovery and catch-up semantics. This change makes no reclamation or retention claim. A future design needs independent power-loss, interrupted-install and lagging-follower coverage before enabling that protocol.

References include the [Raft snapshot requirements](https://raft.github.io/raft.pdf) and [etcd disaster recovery guidance](https://etcd.io/docs/v3.6/op-guide/recovery/).
