# Logmantle v0.2.0 candidate

This revision adds offline backup and restore for a fixed three-voter group. It includes a public Go client, leader-side follower progress and a fix for elections that commit a long previous-term suffix. The segmented storage and authenticated stream protocols remain compatible with v0.1.0.

Before upgrading, check that certificate and CA files contain only PEM certificates and that the private key file contains one unencrypted key. The runtime rejects special files, symbolic links as final credential or log path components, and ambiguous data directory paths. PEM chains are bounded at 16 certificates. Resolve configuration errors before rolling another voter.

For rolling restart, stop one follower, replace the binary, restart with its original ID, disk and credentials, and check that the leader's match index catches up. Repeat with the other follower. Restart the leader last and wait for election and quorum readiness. Preserve read and write deadlines during leadership changes, and resolve unknown append results using the original request. To revert the binary before using new client tooling, restart one voter at a time with v0.1.0 under the same storage assumptions. Never restore a backup over a live or existing voter.

See [recovery](RECOVERY.md), [Go client integration](GO-CLIENT.md) and [operations](OPERATIONS.md) for worked procedures. Online compaction, dynamic membership and single-survivor recovery remain unsupported. Release status and available binaries are recorded on the project's release page.
