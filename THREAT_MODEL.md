# Threat and failure model

A node process owns its data directory and trusts the host, kernel and local storage implementation. Multiple processes sharing one directory are unsupported. Files and directories use owner-only permissions when created. The deployment boundary must prevent untrusted users from replacing data-directory components or access credentials.

Raft assumes crash faults and may face loss, delay, reordering and duplication of messages. Peers are trusted group participants. Public peer authentication is planned for M4 through mutual TLS. A peer holding valid cluster credentials can misbehave beyond the crash-fault model. CRC32C detects accidental corruption, with a finite collision probability, and provides no authenticity.

A process crash stops execution while kernel state can survive. Modeled power loss discards file bytes and namespace updates that have not passed their modeled barriers. The process-crash model can preserve updates visible before synchronization, including a manifest rename. Directory synchronization controls namespace durability separately from file content. The model abstracts away controller defects, filesystem bugs, torn durable sectors, hostile hosts and correlated failures that destroy a majority of durable replicas. An I/O error at a durability boundary leaves an uncertain result and requires stopping the node.

Simulation detects violations within its scheduled transitions and modeled durable views. It excludes Byzantine peers, arbitrary filesystem reordering and corruption that passes all framing and checksum checks. Porcupine verifies bounded histories against the internal sequential specification. A checker timeout or resource-bound result is inconclusive.
