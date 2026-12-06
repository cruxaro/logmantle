# ADR 0002. Atomic log generations

Status: accepted for M1

Use an atomic manifest as the single publication point for both the segment layout and HardState. Put new segments on disk before publishing the manifest. Use copy-on-write for the replaced suffix so the old generation remains usable during a crash. A process crash can leave a rename visible without a completed directory barrier. Reopen therefore establishes a directory barrier before removing unreferenced segments.

The tradeoff is extra disk space for new generations and a bounded active-segment rewrite on append. The live index is derived from the authoritative format. Integrity inspection checks the referenced generation and leaves the directory untouched. Orphans from a transaction are unreachable by clients and are removed only on a successful write-mode reopen.
