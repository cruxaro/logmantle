# Logmantle engineering instructions

Read SPEC.md, PLANS.md, INVARIANTS.md, THREAT_MODEL.md and PROGRESS.md before changing milestone code. Resume from the last verified checkpoint. Preserve unrelated changes and keep milestone commits on main unless the owner requests another branch.

Use Go, Cobra, strict TOML, Protocol Buffers and etcd Raft v3 RawNode. Keep a single authoritative segmented Raft log. Use fixed membership and one partition. Check pinned dependency documentation and the actual APIs before changing integration behavior. Resolve and query Context7 for dependency documentation when available.

Define and test invariants at their ownership boundaries. Persist entries before exposing dependent HardState or peer responses. Stop an affected node after a durability failure. Require a quorum-confirmed ReadIndex and an applied-index barrier for linearizable reads. Treat unexpected snapshots and unsupported membership changes as errors.

Use idiomatic Go and bound input sizes, allocation and queues. Keep failure causes available through error wrapping. Explain ordering and failure boundaries in comments. Use RFC 2119 terms for normative requirements. Avoid em dashes, en dashes, emojis and promotional claims in authored material.

Run applicable targeted tests and the full verification suite before committing. Record measured evidence, maintain the invariant mapping and commit each milestone separately. Stop at unresolved acceptance blockers. Keep the remote private and use ordinary non-force pushes only. Release tags, publication, deployments and purchases require separate authorization.
