# ADR 0006. Versioned stream mutations and client trust

Status: accepted for M5

Legacy normal entries start with protobuf tag 08. Retain that exact decoder for historical appends. New normal entries start with invalid protobuf tag 00, version byte 01 and the canonical MutationV1 protobuf body. The disjoint prefixes keep recovery unambiguous. Reject unknown versions or noncanonical input. A command that is semantically rejected still consumes a Raft entry and never consumes an event offset.

Producer and consumer keys pair the certificate principal with the requested identifier. The two tables each retain at most 1,024 keys without eviction. Compare an exact latest retry against the originally applied payload using its stored offset. Consumers may advance only to an existing logical event offset, with zero as the absent default. Reads and fetch pages are built after ReadIndex on the consensus owner.

The stream service uses a separate listener, protobuf service and CA key set. Peers present voter credentials and stream callers present a stream principal. The stream API grants authenticated clients access to the entire partition. A mutable application credential is the namespace key only through its stable principal.
