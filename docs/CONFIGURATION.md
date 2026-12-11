# Configuration reference

The input is strict TOML, limited to 16 KiB. Unknown keys are rejected. The identity fields are required. The runtime section is required to initialize or run a voter. Paths are interpreted relative to the process working directory unless absolute.

| Setting | Requirement or default |
| --- | --- |
| `cluster_id` | 1 to 64 lowercase ASCII letters, digits or hyphens |
| `node_id` | Stable voter ID 1, 2 or 3 |
| `runtime.data_dir` | Durable data directory with an existing parent |
| `runtime.peer_listen` | Literal IP:port for inbound peer traffic |
| `runtime.peers` | Exactly three distinct voter IDs and literal dial addresses |
| `runtime.peer_tls` | Required `ca`, `cert`, `key` file paths |
| `runtime.tick_ms` | Default 100, range 20 to 1,000 |
| `runtime.peer_timeout_ms` | Default 500, range 50 to 3,000 |
| `runtime.peer_queue` | Default 16, range 1 to 64 packets |
| `runtime.peer_connections` | Default 8, range 2 to 16 |
| `runtime.client_listen` | Optional separate literal IP:port |
| `runtime.client_tls` | Required with client listener, `ca`, `cert`, `key` |
| `runtime.client_connections` | Default 8 when enabled, range 1 to 16 |
| `runtime.operator_listen` | Loopback IP:port, default 127.0.0.1:7900 plus the voter ID |

The peer and client authorities must use separate keys. TLS key files must be private regular files. The certificate namespace uses the lowercase hex SHA-256 of the cluster identifier split into two 32-character DNS labels followed by `.logmantle.invalid`.

| Certificate | Sole DNS SAN | Extended key usage |
| --- | --- | --- |
| Peer voter N | `node-N.peer.<namespace>` | Client authentication and server authentication |
| Stream server N | `node-N.stream.<namespace>` | Server authentication |
| Stream principal P | `client-P.stream.<namespace>` | Client authentication |

The principal consists of 1 to 48 lowercase letters, digits or hyphens and cannot end in a hyphen. The archive includes node1.toml, node2.toml and node3.toml. In the source tree these files live in examples/. SPEC.md in the source root defines the storage and protocol limits.
