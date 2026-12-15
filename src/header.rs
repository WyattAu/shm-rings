//! On-disk ring header: layout, initialization, and validation.
//!
//! The header occupies exactly [`HEADER_SIZE`] (256) bytes at offset 0 of the
//! ring file — four full cache lines, so no header word ever shares a cache
//! line with slot data. All multi-byte fields are atomics because the header
//! is shared, unlocked, between the producer and up to [`MAX_READERS`]
//! consumers, which may live in the same process or in distinct processes
//! mapping the same file.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use crate::error::ShmRingError;
#[cfg(feature = "layout-v2")]
use crate::padding::Padded;

/// Magic marker stored at offset 0: `"RINGSPMC"` as big-endian ASCII.
///
/// (`0x5249` = "RI", `0x4E47` = "NG", `0x5350` = "SP", `0x4D43` = "MC".)
pub const MAGIC: u64 = 0x5249_4E47_5350_4D43;

/// On-disk format version of [`RingHeader`]. Clean-break v1: no byte
/// compatibility with any prior format is attempted or supported. A layout
/// change creates a new version (see `VERSION_V2` under the `layout-v2`
/// feature) instead of reinterpreting existing bytes.
pub const VERSION: u32 = 1;

/// Fixed maximum number of independent reader cursors.
///
/// All [`MAX_READERS`] cursors exist from `create_new` and are initialized to
/// zero. Every cursor participates in backpressure: a reader that never pops
/// pins the ring (the producer stalls once the lag against that cursor
/// reaches the capacity).
pub const MAX_READERS: usize = 8;

/// Size of the serialized v1 header in bytes: four 64-byte cache lines.
///
/// Slot data starts at this offset in the v1 layout, guaranteeing the header
/// and the first slot never share a cache line (no false sharing between
/// index traffic and payload traffic). The v2 layout uses `HEADER_SIZE_V2`
/// (704) instead.
pub const HEADER_SIZE: usize = 256;

/// The shared control block at the start of every ring file.
///
/// Layout (repr(C), 64-byte aligned, 256 bytes total):
///
/// | offset | field           | meaning                                     |
/// |--------|-----------------|---------------------------------------------|
/// | 0      | `magic`         | [`MAGIC`] identity marker                    |
/// | 8      | `version`       | [`VERSION`]                                  |
/// | 12     | `num_readers`   | valid reader cursors (`= MAX_READERS`)       |
/// | 16     | `_pad1`         | explicit pad (offset table stability)       |
/// | 24     | `write_idx`     | total messages ever published                |
/// | 32     | `read_indices`  | per-reader consumed counter (`MAX_READERS`)  |
/// | 96     | `capacity_mask` | `capacity - 1` (capacity is a power of two)  |
/// | 104    | `total_written` | monotonic diagnostic counter                 |
/// | 112    | `_pad_to_256`   | pad out to four cache lines                  |
///
/// The struct is never accessed bytewise; every open maps the file and casts
/// the base pointer here, so all reads/writes go through the atomics.
///
/// Cacheline triage (CACHELINE-STANDARD CL-4, audit CL-A): the offsets below
/// are the on-disk format, machine-checked by the `offset_of!` assertions, so
/// padding cannot be inserted without a `VERSION`-bumping layout change.
/// `magic`/`version`/`num_readers`/`capacity_mask` are written once by
/// [`RingHeader::new`] before the mapping is shared and are read-only
/// afterwards; [`RingHeader::validate`] orders them with `Acquire` loads.
/// `write_idx`/`total_written` have exactly one writer (the producer) and
/// `read_indices[r]` exactly one (reader `r`), but producer and reader state
/// do share lines in this format (see the per-field notes).
#[repr(C, align(64))]
pub struct RingHeader {
    /// Identity marker. Init-only: written before sharing, read-only after.
    magic: AtomicU64,
    /// On-disk format version. Init-only (see `magic`); adjacent to `magic`
    /// is not a false-sharing case because neither is ever written after
    /// open.
    version: AtomicU32,
    /// Provisioned reader count. Init-only (see `magic`).
    num_readers: AtomicU32,
    /// Explicit padding: keeps the offset table below stable.
    _pad1: u64,
    /// Producer-published stream position (single writer: the producer).
    /// Shares a line with `read_indices[0..4]` (reader-written) in the v1
    /// format. That sharing is real, but separating them changes the pinned
    /// on-disk offsets, i.e. a `VERSION`-bumping format change that needs an
    /// ADR; the v1 layout is unchanged here.
    write_idx: AtomicU64,
    /// Per-reader consumed cursors (one writer each: reader `r`).
    /// `read_indices[4..8]` share the next line with `capacity_mask` and
    /// `total_written`; same format-change caveat as `write_idx`.
    read_indices: [AtomicU64; MAX_READERS],
    /// `capacity - 1`. Init-only (see `magic`).
    capacity_mask: AtomicU64,
    /// Monotonic push counter (single writer: the producer).
    total_written: AtomicU64,
    /// Pad out to the documented 256-byte header.
    _pad_to_256: [u64; 18],
}

const _: () = assert!(std::mem::size_of::<RingHeader>() <= HEADER_SIZE);
// Machine-check the on-disk contract: repr(C) fixes the declaration order,
// and these pin the exact file-format offsets. Without repr(C) the compiler
// would be free to reorder fields and the file format would be garbage.
const _: () = assert!(std::mem::offset_of!(RingHeader, magic) == 0);
const _: () = assert!(std::mem::offset_of!(RingHeader, version) == 8);
const _: () = assert!(std::mem::offset_of!(RingHeader, num_readers) == 12);
const _: () = assert!(std::mem::offset_of!(RingHeader, write_idx) == 24);
const _: () = assert!(std::mem::offset_of!(RingHeader, read_indices) == 32);
const _: () = assert!(std::mem::offset_of!(RingHeader, capacity_mask) == 96);
const _: () = assert!(std::mem::offset_of!(RingHeader, total_written) == 104);

impl RingHeader {
    /// Builds the initial header for a freshly created ring.
    ///
    /// Plain (non-atomic) `Atomic*::new` construction is sufficient: at this
    /// point the file has just been created and no other thread or process
    /// can possibly have mapped it yet, so there is no concurrency to order
    /// against. The atomics' values become visible to everyone else through
    /// the `Acquire` loads performed by [`Self::validate`] on open.
    pub fn new(capacity_mask: u64, num_readers: usize) -> Self {
        assert!((1..=MAX_READERS).contains(&num_readers));
        Self {
            magic: AtomicU64::new(MAGIC),
            version: AtomicU32::new(VERSION),
            num_readers: AtomicU32::new(num_readers as u32),
            _pad1: 0,
            write_idx: AtomicU64::new(0),
            read_indices: std::array::from_fn(|_| AtomicU64::new(0)),
            capacity_mask: AtomicU64::new(capacity_mask),
            total_written: AtomicU64::new(0),
            _pad_to_256: [0; 18],
        }
    }

    /// Validates `magic`, `version`, and the structural form of
    /// `capacity_mask`.
    ///
    /// Every load is `Acquire`: this is the first observation any opener
    /// makes of the shared file, and it must synchronize-with the plain
    /// initialization writes from `create_new` (or, for a later opener, with
    /// whatever the previous users published). File-length consistency is
    /// checked by the caller, which knows `size_of::<T>()`.
    pub fn validate(&self) -> Result<(), ShmRingError> {
        let magic = self.magic.load(Ordering::Acquire);
        if magic != MAGIC {
            return Err(ShmRingError::HeaderCorruption {
                field: "magic",
                expected: MAGIC,
                got: magic,
            });
        }
        let version = self.version.load(Ordering::Acquire);
        if version != VERSION {
            return Err(ShmRingError::VersionMismatch {
                expected: VERSION,
                got: version,
            });
        }
        let mask = self.capacity_mask.load(Ordering::Acquire);
        // A valid mask is 2^k - 1 for some k >= 0; the producer-side
        // constructor additionally rejects capacity 1 by rejecting k < 1.
        // `expected: 0` documents "no single required value; structural
        // invariant (mask + 1) must be a power of two".
        if mask == 0 || !(mask + 1).is_power_of_two() {
            return Err(ShmRingError::HeaderCorruption {
                field: "capacity_mask",
                expected: 0,
                got: mask,
            });
        }
        Ok(())
    }

    /// Current value of `write_idx` (total published messages).
    pub fn write_idx(&self, ord: Ordering) -> u64 {
        self.write_idx.load(ord)
    }

    /// Publishes a new `write_idx` value.
    pub fn set_write_idx(&self, v: u64, ord: Ordering) {
        self.write_idx.store(v, ord);
    }

    /// Reads reader `i`'s consumed counter.
    pub fn read_idx(&self, i: usize, ord: Ordering) -> u64 {
        self.read_indices[i].load(ord)
    }

    /// Advances reader `i`'s consumed counter to `v`.
    pub fn set_read_idx(&self, i: usize, v: u64, ord: Ordering) {
        self.read_indices[i].store(v, ord);
    }

    /// `min` over the `num_readers` participating reader cursors: the
    /// position of the slowest participant. Cursors beyond `num_readers`
    /// exist in the file but never take part in backpressure.
    pub fn slowest_read_idx(&self, num_readers: usize, ord: Ordering) -> u64 {
        self.read_indices[..num_readers]
            .iter()
            .map(|r| r.load(ord))
            .fold(u64::MAX, u64::min)
    }

    /// The capacity mask stored at creation time.
    pub fn capacity_mask(&self, ord: Ordering) -> u64 {
        self.capacity_mask.load(ord)
    }

    /// Total successful pushes since creation (diagnostic, monotonically
    /// increasing).
    pub fn total_written(&self, ord: Ordering) -> u64 {
        self.total_written.load(ord)
    }

    /// Bumps `total_written` by one.
    pub fn bump_total_written(&self, ord: Ordering) {
        self.total_written.fetch_add(1, ord);
    }

    /// Number of valid reader cursors (always [`MAX_READERS`] in v1).
    pub fn num_readers(&self, ord: Ordering) -> usize {
        self.num_readers.load(ord) as usize
    }
}

// ---------------------------------------------------------------------------
// v2 layout (feature `layout-v2`)
// ---------------------------------------------------------------------------

/// On-disk format version of [`RingHeaderV2`] (feature `layout-v2`).
///
/// Version 2 keeps the [`MAGIC`] marker at offset 0 and the version word at
/// offset 8 (the frozen detection prefix), moves `capacity_mask` to offset
/// 16, and gives every field written after open its own 64-byte cacheline.
/// Builds without the feature reject it with
/// [`ShmRingError::VersionMismatch`]; no build ever reinterprets v1 bytes as
/// v2 or the reverse.
#[cfg(feature = "layout-v2")]
pub const VERSION_V2: u32 = 2;

/// Size of the serialized [`RingHeaderV2`] in bytes: eleven 64-byte
/// cachelines (feature `layout-v2`).
#[cfg(feature = "layout-v2")]
pub const HEADER_SIZE_V2: usize = 704;

/// The v2 shared control block: one cacheline per post-open writer.
///
/// Layout (`repr(C)`, 64-byte aligned, [`HEADER_SIZE_V2`] = 704 bytes):
///
/// | offset     | field             | meaning                                    |
/// |------------|-------------------|--------------------------------------------|
/// | 0          | `magic`           | [`MAGIC`] identity marker                   |
/// | 8          | `version`         | [`VERSION_V2`]                              |
/// | 12         | `num_readers`     | valid reader cursors                        |
/// | 16         | `capacity_mask`   | `capacity - 1` (capacity is a power of two)  |
/// | 64         | `write_idx`       | total messages ever published               |
/// | 128 + 64*r | `read_indices[r]` | reader `r`'s consumed counter               |
/// | 640        | `total_written`   | monotonic diagnostic counter                |
///
/// Cacheline triage (CL-4): `write_idx` (producer-written), each
/// `read_indices[r]` (written by reader `r` only), and `total_written`
/// (producer-written) each own a full line, so no two independent writers
/// ever invalidate each other's line. Only the init-only fields (`magic`,
/// `version`, `num_readers`, `capacity_mask`) share line 0, and they are
/// never written after the mapping is shared (CL-9).
#[cfg(feature = "layout-v2")]
#[repr(C, align(64))]
pub struct RingHeaderV2 {
    /// Identity marker. Init-only: written before sharing, read-only after.
    magic: AtomicU64,
    /// On-disk format version ([`VERSION_V2`]). Init-only (see `magic`).
    version: AtomicU32,
    /// Provisioned reader count. Init-only (see `magic`).
    num_readers: AtomicU32,
    /// `capacity - 1`. Init-only (see `magic`).
    capacity_mask: AtomicU64,
    /// Pad line 0 out to 64 bytes after the init-only fields.
    _pad0: [u64; 5],
    /// Producer-published stream position (single writer: the producer).
    /// Owns cacheline 1.
    write_idx: Padded<AtomicU64>,
    /// Per-reader consumed cursors (one writer each: reader `r`). Reader `r`
    /// owns cacheline `2 + r`; the producer only reads them (min scan).
    read_indices: [Padded<AtomicU64>; MAX_READERS],
    /// Monotonic push counter (single writer: the producer). Owns the last
    /// cacheline so a diagnostic reader never downgrades `write_idx`.
    total_written: Padded<AtomicU64>,
}

#[cfg(feature = "layout-v2")]
const _: () = assert!(std::mem::size_of::<RingHeaderV2>() == HEADER_SIZE_V2);
// Machine-check the v2 on-disk contract, exactly like v1 above: repr(C)
// fixes the declaration order, these pin the offsets, and the last assertion
// proves the reader cursors end where `total_written`'s line begins (each
// reader cursor is one full cacheline, so no two writers share a line).
#[cfg(feature = "layout-v2")]
const _: () = assert!(std::mem::offset_of!(RingHeaderV2, magic) == 0);
#[cfg(feature = "layout-v2")]
const _: () = assert!(std::mem::offset_of!(RingHeaderV2, version) == 8);
#[cfg(feature = "layout-v2")]
const _: () = assert!(std::mem::offset_of!(RingHeaderV2, num_readers) == 12);
#[cfg(feature = "layout-v2")]
const _: () = assert!(std::mem::offset_of!(RingHeaderV2, capacity_mask) == 16);
#[cfg(feature = "layout-v2")]
const _: () = assert!(std::mem::offset_of!(RingHeaderV2, write_idx) == 64);
#[cfg(feature = "layout-v2")]
const _: () = assert!(std::mem::offset_of!(RingHeaderV2, read_indices) == 128);
#[cfg(feature = "layout-v2")]
const _: () = assert!(std::mem::offset_of!(RingHeaderV2, total_written) == 640);
#[cfg(feature = "layout-v2")]
const _: () = assert!(
    std::mem::offset_of!(RingHeaderV2, read_indices) + MAX_READERS * 64
        == std::mem::offset_of!(RingHeaderV2, total_written)
);

#[cfg(feature = "layout-v2")]
impl RingHeaderV2 {
    /// Builds the initial v2 header for a freshly created ring.
    ///
    /// Same argument as [`RingHeader::new`]: the file was created moments
    /// ago by the caller and no other thread or process can have mapped it
    /// yet, so plain atomic initialization needs no ordering. Openers
    /// synchronize through the `Acquire` loads in [`Self::validate`].
    pub fn new(capacity_mask: u64, num_readers: usize) -> Self {
        assert!((1..=MAX_READERS).contains(&num_readers));
        Self {
            magic: AtomicU64::new(MAGIC),
            version: AtomicU32::new(VERSION_V2),
            num_readers: AtomicU32::new(num_readers as u32),
            capacity_mask: AtomicU64::new(capacity_mask),
            _pad0: [0; 5],
            write_idx: Padded(AtomicU64::new(0)),
            read_indices: std::array::from_fn(|_| Padded(AtomicU64::new(0))),
            total_written: Padded(AtomicU64::new(0)),
        }
    }

    /// Validates `magic`, `version`, and the structural form of
    /// `capacity_mask` (the v2 counterpart of [`RingHeader::validate`]).
    pub fn validate(&self) -> Result<(), ShmRingError> {
        let magic = self.magic.load(Ordering::Acquire);
        if magic != MAGIC {
            return Err(ShmRingError::HeaderCorruption {
                field: "magic",
                expected: MAGIC,
                got: magic,
            });
        }
        let version = self.version.load(Ordering::Acquire);
        if version != VERSION_V2 {
            return Err(ShmRingError::VersionMismatch {
                expected: VERSION_V2,
                got: version,
            });
        }
        let mask = self.capacity_mask.load(Ordering::Acquire);
        if mask == 0 || !(mask + 1).is_power_of_two() {
            return Err(ShmRingError::HeaderCorruption {
                field: "capacity_mask",
                expected: 0,
                got: mask,
            });
        }
        Ok(())
    }

    /// Current value of `write_idx` (total published messages).
    pub fn write_idx(&self, ord: Ordering) -> u64 {
        self.write_idx.load(ord)
    }

    /// Publishes a new `write_idx` value.
    pub fn set_write_idx(&self, v: u64, ord: Ordering) {
        self.write_idx.store(v, ord);
    }

    /// Reads reader `i`'s consumed counter.
    pub fn read_idx(&self, i: usize, ord: Ordering) -> u64 {
        self.read_indices[i].load(ord)
    }

    /// Advances reader `i`'s consumed counter to `v`.
    pub fn set_read_idx(&self, i: usize, v: u64, ord: Ordering) {
        self.read_indices[i].store(v, ord);
    }

    /// `min` over the `num_readers` participating reader cursors.
    pub fn slowest_read_idx(&self, num_readers: usize, ord: Ordering) -> u64 {
        self.read_indices[..num_readers]
            .iter()
            .map(|r| r.load(ord))
            .fold(u64::MAX, u64::min)
    }

    /// The capacity mask stored at creation time.
    pub fn capacity_mask(&self, ord: Ordering) -> u64 {
        self.capacity_mask.load(ord)
    }

    /// Total successful pushes since creation (diagnostic).
    pub fn total_written(&self, ord: Ordering) -> u64 {
        self.total_written.load(ord)
    }

    /// Bumps `total_written` by one.
    pub fn bump_total_written(&self, ord: Ordering) {
        self.total_written.fetch_add(1, ord);
    }

    /// Number of valid reader cursors.
    pub fn num_readers(&self, ord: Ordering) -> usize {
        self.num_readers.load(ord) as usize
    }
}
