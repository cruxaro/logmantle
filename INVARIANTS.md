# Correctness invariants

| ID | Requirement | Status and evidence |
| --- | --- | --- |
| INV-01 | Append success implies quorum durability, commitment and application. | Deferred to M2 |
| INV-02 | Committed entries cannot be overwritten. | Deferred to M1 storage and M2 integration |
| INV-03 | Only committed events may be returned. | Deferred to M2 |
| INV-04 | Logical offsets are monotonic and identify a single committed event. | Deferred to M2 |
| INV-05 | Recovery preserves acknowledged events within the documented failure model. | Deferred to M1 storage and M2 integration |
| INV-06 | Detected corruption cannot be accepted as committed data. | Deferred to M1 |
| INV-07 | A node without quorum cannot acknowledge a new write. | Deferred to M2 |
| INV-08 | A linearizable read requires the quorum-confirmed read barrier and sufficient application. | Deferred to M2 |
| INV-09 | Reject oversized inputs before unbounded allocation or queue growth. | Config covered by TestDecode/max_bytes and TestDecode/oversized. Storage and operation queues are deferred. |
| INV-10 | Equivalent simulator inputs yield equivalent normalized results. | Deferred to M3 |

The fault model excludes Byzantine consensus, malicious disk edits with recomputed checksums and undetected hardware failures. See THREAT_MODEL.md.
