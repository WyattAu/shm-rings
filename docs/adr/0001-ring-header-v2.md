# ADR-0001: RingHeader v2 with cacheline-separated indices behind `layout-v2`

- Status: proposed (v2 implemented behind the default-off `layout-v2` feature; pending owner decision on making it the default)
- Date: 2026-12-15
- Deciders: Wyatt

## Context

`shm-rings` stores a fixed control block at offset 0 of every ring file and the message slots after it. The v1 header (`RingHeader`, `VERSION = 1`, 256 bytes, four cachelines) packs independent writers together:

| offset | cacheline | field | written after open by |
|--------|-----------|-------|-----------------------|
| 0 | 0 | `magic` | nobody (init-only) |
| 8 | 0 | `version` | nobody (init-only) |
| 12 | 0 | `num_readers` | nobody (init-only) |
| 24 | 0 | `write_idx` | producer, every push |
| 32..96 | 0, 1 | `read_indices[0..8]` | reader `r`, every pop, for `[r]` only |
| 96 | 1 | `capacity_mask` | nobody (init-only) |
| 104 | 1 | `total_written` | producer, every push |

So cacheline 0 carries `write_idx` together with `read_indices[0..4]`, and cacheline 1 carries `read_indices[4..8]` together with `total_written`. With N active readers, one producer `Release` store invalidates the line holding four reader cursors, and each reader's cursor store invalidates the producer's `write_idx` line and the other three readers' cursors on it. The producer also `Acquire`-loads every participant cursor on each push for the min-read scan, so the line ping-pongs between producer and readers. This is true cross-process false sharing, not a same-thread artifact.

Commit `ab2ab95` (`perf: cacheline padding burn-down (CL standard)`) fixed the handle-local cases (`claim_base`, `loan_depth`) and explicitly deferred this one: the sharing is real, but separating the fields changes the pinned on-disk offsets, which is a `VERSION`-bumping format change that needs an ADR. Its iai-callgrind numbers (`push_single` 1780 to 1891 Ir, `pop_single` 1780 to 1891, `loan_claim_commit` 1818 to 1927) came from padding the handle, and cachegrind models no coherence, so the false-sharing win is not measurable there; it needs `perf c2c` on a multi-reader workload. `ab2ab95` left the header sharing documented as a known exception.

There is no version negotiation today: `RingHeader::validate` rejects any version other than 1 with `VersionMismatch`.

## Decision

Adopt a v2 header (`RingHeaderV2`, `VERSION_V2 = 2`, `HEADER_SIZE_V2 = 704`) where every field written after open owns a 64-byte cacheline.

| offset | field | written after open by |
|--------|-------|-----------------------|
| 0 | `magic` | nobody (init-only) |
| 8 | `version` = 2 | nobody (init-only) |
| 12 | `num_readers` | nobody (init-only) |
| 16 | `capacity_mask` | nobody (init-only) |
| 64 | `write_idx` | producer |
| 128 + 64*r | `read_indices[r]` | reader `r` |
| 640 | `total_written` | producer |

Slots start at 704, which is still a multiple of 64, so the slot alignment guarantee is unchanged.

Version detection: `magic` at offset 0 (8 bytes) and `version` at offset 8 (`u32`) are a frozen prefix shared by every layout version. The version selects the layout, and therefore the header size and the offset of `capacity_mask` (96 in v1, 16 in v2). There is no in-place upgrade: v1 slots start at 256 and v2 slots at 704, so migrating means creating a v2 ring and copying messages through it.

Compatibility plan:

- Default build (feature off): v1 only. A v2 file fails with `VersionMismatch { expected: 1, got: 2 }`, a loud refusal, never a misinterpretation.
- `layout-v2` build: opens v1 fully (read and write, files untouched) and v2 fully. `create_new` keeps writing v1; v2 creation is explicit via `create_new_v2` / `create_new_with_readers_v2`. The feature is a capability, not a behavior switch, so enabling it transitively cannot silently change the on-disk format.
- Unknown versions are refused with `VersionMismatch`; `expected` names the closest supported version (the base version for older files, the newest known version for newer ones).

Alternatives considered:

- Keep v1 and accept the sharing. Rejected: `ab2ab95` established that the sharing is real, and the fix is cheap once versioned.
- Reorder v1 fields without a version bump. Rejected: the offsets are the format; every already-mapped file would be misread.
- Put `write_idx` and `total_written` on one shared producer line. Rejected: a diagnostic reader of `total_written` can downgrade the producer's hot `write_idx` line, and the uniform "one post-open writer per line" rule prevents future fields from reintroducing sharing.
- Group reader cursors two per line. Rejected: any two readers on one line still falsely share, so the fix would be partial.

## Consequences

- The header grows from 256 to 704 bytes (+448 B per ring file) and slot data moves to offset 704.
- The producer and the readers no longer invalidate each other's lines; each reader's `Release` cursor bump touches only its own line.
- Cost: the producer's min-read scan now touches up to 8 lines (one `Acquire` load per participant) instead of 2. The expected net win on multi-reader workloads is not yet measured with `perf c2c`; that measurement is the main open question before flipping the default.
- Default output stays byte-identical v1, and existing v1 files are untouched.
- API additions under the feature: `VERSION_V2`, `HEADER_SIZE_V2`, `RingHeaderV2`, `SpmcRingBuffer::create_new_v2`, `SpmcRingBuffer::create_new_with_readers_v2`.
- Loom explores interleavings, not layout or coherence, so no new loom model is added: the acquire/release protocol is unchanged and the existing models stay green with the feature enabled.
- `status` files are a separate format (`PodStatus`) and are unaffected.

## Open questions

1. When to flip `create_new` to v2, and whether v1 stays writable afterwards. Owner decision.
2. Whether v3 should scale the reader-index region with `num_readers` (dynamic header) instead of always reserving 8 lines. Owner decision.
3. `perf c2c` numbers on the estate's real multi-reader workload before the default flip.
