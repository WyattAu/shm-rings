# Cacheline exceptions record (CL standard)

Status: recorded 2026-12-22 by the cacheline burn-down batch 5.
Checker: `engineering-standards/scripts/check-cacheline-discipline.py`
(advisory). Standard: `engineering-standards/docs/CACHELINE-STANDARD.md`.

The checker is a static heuristic and ignores comments, so these
dispositions live here instead of in code comments. Every entry is a
finding the checker still reports, with the reason it is not padded.

## RingHeader (v1, src/header.rs:78-96)

| Field pair | Class | Why not padded |
|---|---|---|
| magic, version | init-only | Written once at creation, read-only after. |
| version, num_readers | init-only | Same. |
| write_idx, read_indices | format-frozen | The v1 shared-memory layout is an on-disk ABI. Padding it changes offsets for every existing consumer. |
| read_indices, capacity_mask | format-frozen | Same. |
| capacity_mask, total_written | format-frozen | Same. |

The v1 false sharing is real (write_idx shares a line with read
indices). The fix is the v2 layout: ADR `docs/adr/0001-ring-header-v2.md`
(704-byte header, one line per writer/reader index), shipped behind the
default-off `layout-v2` feature. v1 stays byte-compatible until the v2
default flip is decided.

## RingHeaderV2 (src/header.rs:273-277)

Init-only line 0 (`magic`, `version`, `num_readers`, `capacity_mask`):
written at creation, read-only afterwards, so their adjacency carries
no cross-thread write traffic. The mutable indices in v2 are already
one per cacheline by construction (machine-checked with `offset_of!`
const assertions).

## LoomRing (src/loom_ring.rs:48)

`write_idx` / `read_indices` in the loom test double: loom proves
protocol interleavings, not coherence, so padding the double changes
nothing it can observe. The production ring's cursors are already
padded (CL-6).
