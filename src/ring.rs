//! The ring itself: [`SpmcRingBuffer`].
//!
//! # Memory ordering — the complete argument
//!
//! This crate contains exactly two synchronization protocols and zero
//! `SeqCst` operations. Everything is acquire/release on two families of
//! index atomics; slot payloads move with plain volatile (non-atomic) loads
//! and stores. The protocols:
//!
//! **Publish (producer, [`SpmcRingBuffer::try_push`]):**
//!
//! ```text
//! 1. write slot bytes        volatile store, plain program order
//! 2. write_idx += 1          Release store
//! ```
//!
//! **Observe (consumer, [`SpmcRingBuffer::try_pop`]):**
//!
//! ```text
//! 3. read write_idx          Acquire load
//! 4. read slot bytes         volatile load
//! 5. read_idx += 1           Release store (to the reader's own cursor)
//! ```
//!
//! Steps 1–4 are the textbook release/acquire message-passing pattern
//! (C++ §32.4, "promotion" of release-consume to release-acquire): the
//! `Release` store in step 2 guarantees that *every* byte written by the
//! program before it — including the volatile slot write in step 1 — is
//! visible to any thread whose `Acquire` load of `write_idx` (step 3) reads
//! the stored value or anything ordered after it. The consumer therefore
//! never observes a partially written or stale slot for an index it has
//! legitimately acquired.
//!
//! **Reclaim protection (the other half):** the producer computes
//! `min(read_indices)` with `Acquire` loads (step 6) and refuses to push
//! when `write_idx - min >= capacity`. The reader's cursor bump in step 5 is
//! a `Release` store, so the pair (5, 6) is a second message-passing edge in
//! the opposite direction: when the producer *sees* a cursor advance, every
//! volatile slot read that reader performed *before* the bump is ordered
//! before the producer's subsequent slot write. Concretely: the producer can
//! never overwrite the slot under a reader's cursor until that reader has
//! published (via its own `Release` bump) that it is done reading it. This
//! is the core safety property: **no overwrite before the slowest read**.
//!
//! **Why no `SeqCst` is needed:** `SeqCst` is required when multiple
//! *independently ordered* atomics must agree on one global interleaving
//! (e.g. Dekker-style store/load flags). Here there is only *one* producer
//! (its `write_idx` is `Relaxed`-loaded/mutated by itself alone and
//! `Release`-published) and each reader owns exactly one cursor (again
//! written only by its owner). Every cross-thread happens-before edge that
//! matters is a single store→load pair on a single atomic, which
//! acquire/release fully orders. Independent per-reader cursors create no
//! composite invariant requiring a global order.
//!
//! **Dat3 (different atomics, different orderings) safety:** mixed ordering
//! across *different* atomic variables is a classic hazard only when the
//! algorithm derives a guarantee from the *relative* order of two unrelated
//! atomics. That never happens here: index atomics are the only
//! synchronization points, and slot data is *never* accessed atomically —
//! its visibility is always borrowed from the index protocol above. The
//! `Relaxed` uses (producer-side `write_idx` read, `total_written` counter)
//! are confined to values with a single writer whose ordering is irrelevant
//! to correctness: `write_idx` is read `Relaxed` only by its sole writer (to
//! read its own last store, which program order already guarantees), and
//! `total_written` is a monotonically growing diagnostic.
//!
//! # Orderings added in v0.2 — zero-copy loans ([`crate::loan`])
//!
//! A loan reuses the *observe* protocol unchanged and defers the reclaim
//! edge:
//!
//! ```text
//! 3'. claim:   read write_idx   (Acquire)   -- publish edge, same as (3)
//!              read cursor      (Acquire)
//! 4'. hold:    deref loan       (volatile-free read through &T)
//! 5'. commit:  cursor = idx + 1 (Release)   -- reclaim edge, same as (5)
//! ```
//!
//! The loan's safety rests on the same core invariant as `try_pop`: the
//! producer can overwrite slot `i` only when *every* reader cursor is past
//! `i`. While a loan at index `i` is open, the reader's cursor stays ≤ `i`
//! (commits are strictly FIFO through an `index == cursor` check), so the
//! slot is pinned and the `&T` handed out dereferences race-free. `commit`
//! performs exactly step 5'; `abort` rewinds the handle-local claim
//! pipeline without touching the shared cursor; the per-handle loan-depth
//! counter blocks `try_pop` for a reader with open loans, so the cursor
//! cannot sneak past a live loan from the same handle.
//!
//! # Orderings added in v0.2 — notification handshake (`crate::notify`)
//!
//! The eventfd wakeup is a third message-passing edge chained *after* the
//! publish edge:
//!
//! ```text
//! producer: 1. write slot bytes  2. write_idx += 1 (Release)  3. write(eventfd)
//! consumer: a. read write_idx    (Acquire)  → empty?
//!           b. read(eventfd)     — blocks if the producer has not yet run (3)
//!           c. goto observe protocol (3–5 above)
//! ```
//!
//! Correctness requires signal-*after*-publish ((2) before (3), program
//! order on the producer) and check-*before*-wait ((a) before (b), program
//! order on the consumer). There is no lost-wakeup window: eventfd is an
//! accumulating counter, not a compare-value, so a signal that lands
//! between (a) and (b) is consumed by (b) instead of being missed. When the
//! consumer wakes from (b), the kernel's read/write ordering gives
//! happens-before from the producer's (3) — and hence transitively from the
//! Release store in (2) — to everything the consumer does after (c), so the
//! post-wakeup `Acquire` load of `write_idx` observes the new message. The
//! loom model `model_notify_no_lost_wakeup` proves the user-space shape of
//! this handshake (publish → bump, observe-bump → see-message) exhaustively.
//!
//! # Single-producer contract
//!
//! Exactly one thread (in one process) may push at a time. This is enforced
//! in Rust by `try_push(&mut self, ...)` — the borrow checker makes a second
//! concurrent producer impossible for handles within one process, and
//! operators must ensure one producer per file across processes. Readers are
//! the opposite: [`SpmcRingBuffer::try_pop`] takes `&self`, so any number of
//! reader handles — shared across threads or processes — consume
//! concurrently and independently.
//!
//! # Cross-process notes
//!
//! All state lives in the shared mapping; every handle derived from
//! `open_existing` cooperates through the same atomics. On cache-coherent
//! architectures (x86-64, aarch64, ...) atomics and volatile accesses are
//! coherent across processes mapping the same file, which is precisely the
//! deployment this crate targets.

use std::fmt;
use std::marker::PhantomData;
use std::mem::{align_of, size_of};
use std::path::{Path, PathBuf};
use std::sync::atomic::{
    AtomicU32, AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};

use memmap2::MmapMut;
use zerocopy::{FromBytes, Immutable};

use crate::error::ShmRingError;
use crate::header::{RingHeader, HEADER_SIZE, MAGIC, MAX_READERS, VERSION};
#[cfg(feature = "layout-v2")]
use crate::header::{RingHeaderV2, HEADER_SIZE_V2, VERSION_V2};
use crate::padding::Padded;

/// Which header layout an open ring handle uses.
///
/// The version word at offset 8 of the mapping is the discriminator (the
/// `magic`/`version` prefix is frozen across layouts); see
/// `docs/adr/0001-ring-header-v2.md`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Layout {
    /// 256-byte [`RingHeader`] (`VERSION` 1).
    V1,
    /// 704-byte [`RingHeaderV2`] (`VERSION_V2` 2, feature `layout-v2`).
    #[cfg(feature = "layout-v2")]
    V2,
}

impl Layout {
    /// Size of this layout's header, which is also the slot data offset.
    fn header_size(self) -> usize {
        match self {
            Self::V1 => HEADER_SIZE,
            #[cfg(feature = "layout-v2")]
            Self::V2 => HEADER_SIZE_V2,
        }
    }
}

/// [`ShmRingError::VersionMismatch`] naming the closest supported version.
///
/// Older-than-base files point at the base version; newer files point at the
/// newest version this build can interpret (which is v1 without the
/// `layout-v2` feature and v2 with it).
fn unsupported_version(got: u32) -> ShmRingError {
    #[cfg(feature = "layout-v2")]
    let newest = VERSION_V2;
    #[cfg(not(feature = "layout-v2"))]
    let newest = VERSION;
    ShmRingError::VersionMismatch {
        expected: if got < VERSION { VERSION } else { newest },
        got,
    }
}

/// Typed view over whichever header version an open handle uses.
///
/// Every accessor dispatches on the version once; the match is a single
/// predictable branch and, in a build without `layout-v2`, the enum has one
/// variant so the dispatch compiles away entirely.
#[derive(Clone, Copy)]
pub(crate) enum HeaderPtr {
    /// v1 header at the base of the mapping.
    V1(*mut RingHeader),
    /// v2 header at the base of the mapping (feature `layout-v2`).
    #[cfg(feature = "layout-v2")]
    V2(*mut RingHeaderV2),
}

/// Dispatches one header accessor to the layout this handle opened.
///
/// `$p` is the binding each match arm introduces; the expression `$e` is
/// written at the call site in terms of it.
macro_rules! dispatch {
    ($self:ident, $p:ident, $e:expr) => {
        match $self {
            // SAFETY: each variant holds a pointer to a fully initialized
            // header at the base of the mapping owned by the ring handle.
            // Headers contain only atomics, so a shared reference is valid
            // for the duration of the expression and cannot be invalidated
            // by concurrent writers.
            Self::V1($p) => unsafe { $e },
            #[cfg(feature = "layout-v2")]
            // SAFETY: same argument as the v1 arm.
            Self::V2($p) => unsafe { $e },
        }
    };
}

impl HeaderPtr {
    pub(crate) fn write_idx(self, ord: std::sync::atomic::Ordering) -> u64 {
        dispatch!(self, p, (&*p).write_idx(ord))
    }

    pub(crate) fn set_write_idx(self, v: u64, ord: std::sync::atomic::Ordering) {
        dispatch!(self, p, (&*p).set_write_idx(v, ord))
    }

    pub(crate) fn read_idx(self, i: usize, ord: std::sync::atomic::Ordering) -> u64 {
        dispatch!(self, p, (&*p).read_idx(i, ord))
    }

    pub(crate) fn set_read_idx(self, i: usize, v: u64, ord: std::sync::atomic::Ordering) {
        dispatch!(self, p, (&*p).set_read_idx(i, v, ord))
    }

    pub(crate) fn slowest_read_idx(
        self,
        num_readers: usize,
        ord: std::sync::atomic::Ordering,
    ) -> u64 {
        dispatch!(self, p, (&*p).slowest_read_idx(num_readers, ord))
    }

    pub(crate) fn total_written(self, ord: std::sync::atomic::Ordering) -> u64 {
        dispatch!(self, p, (&*p).total_written(ord))
    }

    pub(crate) fn bump_total_written(self, ord: std::sync::atomic::Ordering) {
        dispatch!(self, p, (&*p).bump_total_written(ord))
    }

    pub(crate) fn num_readers(self, ord: std::sync::atomic::Ordering) -> usize {
        dispatch!(self, p, (&*p).num_readers(ord))
    }
}

/// Mapping size at which hugepage advice is worthwhile: 2 MiB, the x86
/// transparent huge page size (HUGEPAGES-STANDARD HP-2). Smaller mappings
/// keep the kernel default: a 4 KiB page is already the right granularity.
const THP_MIN_BYTES: usize = 2 * 1024 * 1024;

/// Best-effort `MADV_HUGEPAGE` on a mapping (HUGEPAGES-STANDARD HP-2/HP-3).
///
/// Returns whether the kernel accepted the advice. Callers record the answer
/// and carry on either way: with THP disabled, on a regular-file backing
/// (HP-6: THP backs shmem/tmpfs, not the page cache), or on any refusal, the
/// ring is still correct on 4 KiB pages. memmap2 wraps `madvise(2)` safely,
/// so this adds no unsafe block.
fn advise_hugepages(mmap: &MmapMut) -> bool {
    if mmap.len() < THP_MIN_BYTES {
        return false;
    }
    mmap.advise(memmap2::Advice::HugePage).is_ok()
}

/// A fixed-capacity, single-producer / multi-consumer, lock-free ring buffer
/// backed by a shared-memory-mapped file.
///
/// See the [module documentation](self) for the memory-ordering argument and
/// the single-producer contract.
///
/// # Type parameter bounds and why they exist
///
/// * `T: Copy` — slots are overwritten in place by volatile writes. A type
///   with a `Drop` impl would leak/double-run destructors when the producer
///   laps a slot; `Copy` (which forbids `Drop`) rules that out, and makes the
///   bitwise `write_volatile`/`read_volatile` moves well-defined.
/// * `T: FromBytes` — the producer writes raw bytes into slots that may
///   previously have contained *any* bit pattern (fresh zeroed pages or a
///   lapped old message). `FromBytes` is zerocopy's machine-checked proof
///   that every bit pattern is a valid `T`, so reading a slot can never
///   produce an invalid value (no UB via invalid enum discriminants, null
///   `NonNull`s, etc.).
/// * `T: Immutable` — the mapping is read through `&self` handles by
///   consumers, yet written by the producer. `Immutable` proves `T` contains
///   no `UnsafeCell`/interior mutability, so the volatile write through a
///   pointer derived from a shared mapping cannot create a `&T` to a cell
///   that is being mutated — without it, the read side would be UB.
///
/// Additionally, `align_of::<T>()` must not exceed 64 (the header/first-slot
/// alignment guarantee); both constructors panic if it is, since it is a
/// static property of `T`, not a runtime condition.
pub struct SpmcRingBuffer<T: Copy + FromBytes + Immutable> {
    /// The mapped ring file. Owns the address range that every raw pointer
    /// below points into. The mapping's address is fixed by the OS for as
    /// long as this value lives, and does not change when the struct is
    /// moved (only the handle moves; the mapping does not).
    mmap: MmapMut,
    /// Self-referential pointer to the header at the base of `mmap`.
    ///
    /// # Self-referential layout (deliberate, and sound)
    ///
    /// `header` is `mmap.as_ptr()` cast to the header struct of the version
    /// found on open. This is not a fragile "pointer into a struct that may
    /// move" pattern: the pointer targets the *mapping*, not the struct.
    /// `MmapMut` is a handle (an address + length obtained from `mmap(2)`);
    /// moving `SpmcRingBuffer` moves the handle, and the mapped pages stay
    /// at the same virtual address until `MmapMut` is dropped, at which
    /// point the mapping is unmapped and this pointer must never be used
    /// again (it isn't - no method runs after `Drop` starts).
    header: HeaderPtr,
    /// Byte offset where slot data begins: the header size of the layout
    /// this handle opened (256 for v1, 704 for v2).
    data_offset: usize,
    /// Number of slots; always a power of two (validated by the
    /// constructors).
    capacity: usize,
    /// Path the ring was created from or opened at.
    path: PathBuf,
    /// Whether `MADV_HUGEPAGE` was accepted for `mmap` at construction
    /// (see [`Self::thp_advised`]; HUGEPAGES-STANDARD HP-2).
    thp_advised: bool,
    /// Per-reader claim pipelines for zero-copy loans (see [`crate::loan`]).
    ///
    /// `claim_base[r]` is the next stream index this *handle* will hand out
    /// to a claim on reader `r`. It is handle-local bookkeeping (never
    /// touches the file format): the shared cursor remains the single source
    /// of truth for what has been consumed. Whenever `claim_base[r]` falls
    /// behind the shared cursor (external pops, pipeline rewind), the next
    /// claim realigns it with `max(claim_base, cursor)`.
    ///
    /// Each cursor is [`Padded`]: one handle can serve several readers from
    /// different threads (the claim CAS retries on concurrent claims), and
    /// eight bare `AtomicU64`s would all sit on one line, so reader `r`'s
    /// CAS would invalidate reader `s`'s line (CL-4, CL-7). Cost:
    /// `MAX_READERS * 64 B` = 512 B for this array instead of 64 B, paid
    /// once per open handle.
    pub(crate) claim_base: [Padded<AtomicU64>; MAX_READERS],
    /// Per-reader count of outstanding loans issued by this handle.
    ///
    /// Non-zero blocks `try_pop` for that reader with
    /// [`ShmRingError::LoanOutstanding`]: popping past an open loan would
    /// un-pin the loaned slot and void the loan's safety guarantee. Padded
    /// for the same reason as `claim_base` (CL-4, CL-7): 512 B instead of
    /// 64 B, once per handle.
    pub(crate) loan_depth: [Padded<AtomicU64>; MAX_READERS],
    /// Pins the `T` parameter (the mapping is untyped bytes).
    _marker: PhantomData<T>,
}

// SAFETY: SpmcRingBuffer is Send because it owns its entire state: the mmap
// owns the shared pages, `header` points only into that mapping, and every
// piece of cross-thread state (`write_idx`, `read_indices`, `total_written`)
// is an atomic. `capacity`/`path` are immutable after construction. There is
// no `Rc`/raw non-atomic shared mutable state, so sending the handle to
// another thread transfers ownership soundly.
unsafe impl<T: Copy + FromBytes + Immutable> Send for SpmcRingBuffer<T> {}

// SAFETY: SpmcRingBuffer is Sync because every access to shared state from a
// `&self` handle is either (a) an atomic read/write on the header (acquire/
// release protocols documented in the module docs — no data race), (b) a
// volatile access to slot bytes whose visibility is ordered by those same
// index atomics (so no torn/stale reads beyond the documented semantics), or
// (c) an immutable field read (`capacity`, `path`). `T: Immutable` rules out
// interior mutability in payloads, making the producer's volatile writes
// through the shared mapping race-free-by-ordering rather than UB.
unsafe impl<T: Copy + FromBytes + Immutable> Sync for SpmcRingBuffer<T> {}

impl<T: Copy + FromBytes + Immutable> SpmcRingBuffer<T> {
    /// Creates a new ring file at `path` with `capacity` slots.
    ///
    /// Fails with [`ShmRingError::InvalidCapacity`] unless `capacity` is a
    /// non-zero power of two, and with [`ShmRingError::AlreadyExists`] if
    /// `path` exists. Creation is exclusive by design: re-initializing an
    /// existing ring file (the `File::create` truncation footgun) would
    /// silently corrupt every process still mapped to it. Use
    /// [`Self::open_existing`] for existing rings.
    ///
    /// Provisions all [`MAX_READERS`] reader cursors as participants; see
    /// [`Self::create_new_with_readers`] to provision fewer.
    ///
    /// Mappings of 2 MiB or more are advised `MADV_HUGEPAGE` after the
    /// mapping is made (HUGEPAGES-STANDARD HP-2); the advice is best-effort
    /// and its outcome is reported by [`Self::thp_advised`]. THP only backs a
    /// file mapping on tmpfs/shmem: on a regular-file `path` the advice is
    /// accepted but ineffective, and huge pages there require hugetlbfs,
    /// which this crate does not map (HP-6).
    ///
    /// # Panics
    ///
    /// Panics if `align_of::<T>() > 64` (static property of `T`).
    pub fn create_new(path: impl AsRef<Path>, capacity: usize) -> Result<Self, ShmRingError> {
        Self::create_new_with_readers(path, capacity, MAX_READERS)
    }

    /// [`Self::create_new`], but with only the first `num_readers` reader
    /// cursors participating.
    ///
    /// Backpressure is computed against the slowest *participant*; cursors
    /// beyond `num_readers` exist in the file but never gate the producer,
    /// and consumer calls with `reader_id >= num_readers` fail with
    /// [`ShmRingError::InvalidReaderId`]. Provision exactly the readers you
    /// will run: `create_new` defaults to all [`MAX_READERS`].
    ///
    /// # Panics
    ///
    /// Panics if `num_readers` is zero or exceeds [`MAX_READERS`], or if
    /// `align_of::<T>() > 64`.
    pub fn create_new_with_readers(
        path: impl AsRef<Path>,
        capacity: usize,
        num_readers: usize,
    ) -> Result<Self, ShmRingError> {
        Self::create_with_layout(path.as_ref(), capacity, num_readers, Layout::V1)
    }

    /// [`Self::create_new`], but writes the v2 header layout (feature
    /// `layout-v2`).
    ///
    /// The default [`Self::create_new`] always writes v1, even in a build
    /// with `layout-v2` enabled: the feature is a capability, not a
    /// behavior switch, so enabling it cannot silently change the on-disk
    /// format. Both layouts are opened through [`Self::open_existing`],
    /// which detects the version.
    #[cfg(feature = "layout-v2")]
    pub fn create_new_v2(path: impl AsRef<Path>, capacity: usize) -> Result<Self, ShmRingError> {
        Self::create_new_with_readers_v2(path, capacity, MAX_READERS)
    }

    /// [`Self::create_new_with_readers`], but writes the v2 header layout
    /// (feature `layout-v2`).
    ///
    /// # Panics
    ///
    /// Same as [`Self::create_new_with_readers`].
    #[cfg(feature = "layout-v2")]
    pub fn create_new_with_readers_v2(
        path: impl AsRef<Path>,
        capacity: usize,
        num_readers: usize,
    ) -> Result<Self, ShmRingError> {
        Self::create_with_layout(path.as_ref(), capacity, num_readers, Layout::V2)
    }

    /// Shared body of the `create_new*` constructors.
    fn create_with_layout(
        path: &Path,
        capacity: usize,
        num_readers: usize,
        layout: Layout,
    ) -> Result<Self, ShmRingError> {
        if capacity == 0 || !capacity.is_power_of_two() {
            return Err(ShmRingError::InvalidCapacity { got: capacity });
        }
        assert!(
            (1..=MAX_READERS).contains(&num_readers),
            "num_readers must be in 1..={MAX_READERS}"
        );
        assert!(
            align_of::<T>() <= 64,
            "align_of::<T>() must be <= 64 (the header/slot alignment guarantee)"
        );
        assert!(
            size_of::<T>() > 0,
            "zero-sized record types are not supported: every slot must occupy bytes in the mapping"
        );
        let path = path.to_path_buf();
        if path.exists() {
            return Err(ShmRingError::AlreadyExists);
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|e| match e.kind() {
                std::io::ErrorKind::AlreadyExists => ShmRingError::AlreadyExists,
                _ => ShmRingError::Io(e),
            })?;
        let data_offset = layout.header_size();
        let len = (data_offset + capacity * size_of::<T>()) as u64;
        file.set_len(len)?;

        // SAFETY: `file` is a valid opened file handle of length `len` >= 1;
        // memmap2 maps it MAP_SHARED for mutation. No aliasing mapping of
        // this brand-new file exists yet.
        let mut mmap = unsafe { MmapMut::map_mut(&file) }?;
        drop(file);

        // HP-2/HP-3: large long-lived ring mappings get hugepage advice.
        // Best-effort: the flag records the outcome and a kernel refusal is
        // never an error (the ring is correct on 4 KiB pages).
        let thp_advised = advise_hugepages(&mmap);

        let mask = (capacity - 1) as u64;
        let base: *mut u8 = mmap.as_mut_ptr();
        let header = match layout {
            Layout::V1 => {
                // SAFETY: `mmap` covers `len` >= HEADER_SIZE ==
                // size_of::<RingHeader>() bytes, is page-aligned (and 64 >=
                // page alignment), and the header is fully initialized
                // before any other thread or process can map this brand-new
                // file. The plain `ptr::write` is therefore safe: there is
                // no concurrent observer yet; later openers synchronize via
                // the Acquire loads in `RingHeader::validate`.
                unsafe {
                    base.cast::<RingHeader>()
                        .write(RingHeader::new(mask, num_readers))
                };
                HeaderPtr::V1(base.cast())
            }
            #[cfg(feature = "layout-v2")]
            Layout::V2 => {
                // SAFETY: same argument as the v1 arm; `len` is
                // HEADER_SIZE_V2 + slots, so the v2 header fits and is
                // 64-byte aligned at the page-aligned base.
                unsafe {
                    base.cast::<RingHeaderV2>()
                        .write(RingHeaderV2::new(mask, num_readers))
                };
                HeaderPtr::V2(base.cast())
            }
        };

        Ok(Self {
            mmap,
            header,
            data_offset,
            capacity,
            path,
            thp_advised,
            claim_base: std::array::from_fn(|_| Padded(AtomicU64::new(0))),
            loan_depth: std::array::from_fn(|_| Padded(AtomicU64::new(0))),
            _marker: PhantomData,
        })
    }

    /// Opens an existing ring file for use.
    ///
    /// Validates the header (`magic`, `version`, mask structure — all with
    /// `Acquire` loads) and checks the file is large enough for the header
    /// plus the `capacity * size_of::<T>()` slots the header's mask implies.
    ///
    /// # Errors
    ///
    /// * [`ShmRingError::FileTooShort`] — file smaller than the layout needs.
    /// * [`ShmRingError::HeaderCorruption`] — bad magic or impossible mask.
    /// * [`ShmRingError::VersionMismatch`] — file written by another version.
    ///
    /// The mapping receives the same best-effort `MADV_HUGEPAGE` advice as
    /// [`Self::create_new`] (HUGEPAGES-STANDARD HP-2), reported by
    /// [`Self::thp_advised`].
    ///
    /// # Panics
    ///
    /// Panics if `align_of::<T>() > 64`.
    pub fn open_existing(path: impl AsRef<Path>) -> Result<Self, ShmRingError> {
        assert!(
            align_of::<T>() <= 64,
            "align_of::<T>() must be <= 64 (the header/slot alignment guarantee)"
        );
        assert!(
            size_of::<T>() > 0,
            "zero-sized record types are not supported: every slot must occupy bytes in the mapping"
        );
        let path = path.as_ref().to_path_buf();
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)?;

        // Header-only size floor before mapping: mapping a smaller file and
        // reading the header would itself be out-of-bounds. Every layout is
        // at least one v1 header, so this floor is version-independent.
        let file_len = file.metadata()?.len();
        if file_len < HEADER_SIZE as u64 {
            return Err(ShmRingError::FileTooShort {
                expected: HEADER_SIZE as u64,
                got: file_len,
            });
        }

        // SAFETY: `file` is a valid opened file handle (length already
        // checked >= HEADER_SIZE); memmap2 maps it MAP_SHARED read/write.
        let mmap = unsafe { MmapMut::map_mut(&file) }?;
        drop(file);

        let base: *mut u8 = mmap.as_ptr().cast_mut();
        // SAFETY: the mapping covers file_len >= HEADER_SIZE bytes and is
        // page-aligned. `magic` is an AtomicU64 at offset 0 in every header
        // version, fully initialized before the file was ever shared.
        let magic = unsafe { &*base.cast::<AtomicU64>() }.load(Acquire);
        if magic != MAGIC {
            return Err(ShmRingError::HeaderCorruption {
                field: "magic",
                expected: MAGIC,
                got: magic,
            });
        }
        // SAFETY: same mapping; the version word is an AtomicU32 at offset 8
        // in every header version (the frozen detection prefix documented in
        // `header.rs`).
        let version = unsafe { &*base.add(8).cast::<AtomicU32>() }.load(Acquire);

        let (header, data_offset, mask) = match version {
            VERSION => {
                // SAFETY: file_len >= HEADER_SIZE and the base is
                // page-aligned, satisfying RingHeader's 64-byte alignment;
                // the header region is fully initialized.
                let hdr: &RingHeader = unsafe { &*base.cast::<RingHeader>() };
                hdr.validate()?;
                (
                    HeaderPtr::V1(base.cast()),
                    HEADER_SIZE,
                    hdr.capacity_mask(Acquire),
                )
            }
            #[cfg(feature = "layout-v2")]
            VERSION_V2 => {
                if file_len < HEADER_SIZE_V2 as u64 {
                    return Err(ShmRingError::FileTooShort {
                        expected: HEADER_SIZE_V2 as u64,
                        got: file_len,
                    });
                }
                // SAFETY: file_len >= HEADER_SIZE_V2 and the base is
                // page-aligned, satisfying RingHeaderV2's 64-byte alignment;
                // the header region is fully initialized.
                let hdr: &RingHeaderV2 = unsafe { &*base.cast::<RingHeaderV2>() };
                hdr.validate()?;
                (
                    HeaderPtr::V2(base.cast()),
                    HEADER_SIZE_V2,
                    hdr.capacity_mask(Acquire),
                )
            }
            got => return Err(unsupported_version(got)),
        };

        let capacity = (mask + 1) as usize;
        let expected = (data_offset + capacity * size_of::<T>()) as u64;
        if file_len < expected {
            return Err(ShmRingError::FileTooShort {
                expected,
                got: file_len,
            });
        }

        // HP-2/HP-3: same best-effort hugepage advice as `create_new`.
        let thp_advised = advise_hugepages(&mmap);

        Ok(Self {
            mmap,
            header,
            data_offset,
            capacity,
            path,
            thp_advised,
            claim_base: std::array::from_fn(|_| Padded(AtomicU64::new(0))),
            loan_depth: std::array::from_fn(|_| Padded(AtomicU64::new(0))),
            _marker: PhantomData,
        })
    }

    /// Shared view of the header, dispatched on the layout version.
    pub(crate) fn hdr(&self) -> HeaderPtr {
        self.header
    }

    /// Pointer to slot `idx` (unmasked `u64` index; masked here).
    pub(crate) fn slot_ptr(&self, idx: u64) -> *mut T {
        let slot = (idx & (self.capacity as u64 - 1)) as usize;
        let offset = self.data_offset + slot * size_of::<T>();
        // SAFETY: `self.mmap.as_ptr()` is the mapping base; the mapping is
        // `data_offset + capacity * size_of::<T>()` bytes long and
        // `offset + size_of::<T>()` == that length exactly at `slot ==
        // capacity - 1`, so the byte range is in-bounds. Alignment holds:
        // the data offset (256 or 704, both multiples of 64) and the slot
        // stride are multiples of `align_of::<T>()` (<= 64, checked by the
        // constructors), and the base is page-aligned.
        unsafe { self.mmap.as_ptr().cast_mut().byte_add(offset).cast::<T>() }
    }

    /// Publishes one message.
    ///
    /// Returns `false` — without writing anything — when the slowest reader
    /// lags this push by the full capacity (backpressure). This is the only
    /// flow-control mechanism; there is no overwrite mode.
    ///
    /// Ordering protocol: volatile slot write, then `Release` store of
    /// `write_idx + 1` (see the module docs).
    pub fn try_push(&mut self, value: &T) -> bool {
        let hdr = self.hdr();
        // Relaxed: only this thread writes write_idx; program order lets us
        // read our own last store.
        let w = hdr.write_idx(Relaxed);
        // Acquire: synchronizes with each reader's Release cursor-bump, so a
        // cursor we observe as advanced implies that reader finished its
        // volatile reads of the slots behind the cursor. Only participating
        // readers (0..num_readers) count; unused slots never block.
        let num_readers = hdr.num_readers(Acquire);
        let min_read = hdr.slowest_read_idx(num_readers, Acquire);
        if w - min_read >= self.capacity as u64 {
            return false;
        }

        let slot = self.slot_ptr(w);
        // SAFETY: `slot` is in-bounds and aligned (see `slot_ptr`); writing
        // `*value` (a `Copy` type) copies exactly `size_of::<T>()` bytes.
        // This happens BEFORE the Release store below, publishing the bytes
        // to any thread that acquires the new write_idx.
        unsafe { std::ptr::write_volatile(slot, *value) };

        // Release: publishes the slot bytes (message passing, module docs).
        hdr.set_write_idx(w + 1, Release);
        // Relaxed diagnostic counter; no invariant depends on it.
        hdr.bump_total_written(Relaxed);
        true
    }

    /// Consumes the next message for reader `reader_id`.
    ///
    /// Each of the [`MAX_READERS`] readers independently walks the full
    /// message stream (broadcast semantics). Returns `Ok(None)` when the
    /// reader has caught up with the producer.
    ///
    /// Ordering protocol: `Acquire` load of `write_idx`, volatile slot read,
    /// `Release` store of the reader's own cursor (see the module docs).
    pub fn try_pop(&self, reader_id: usize) -> Result<Option<T>, ShmRingError> {
        self.check_reader(reader_id)?;
        // Loan guard: popping while a zero-copy loan is open would advance
        // the cursor over (or past) the loaned slot and un-pin it. See the
        // `loan` module for the exact validity contract.
        if self.loan_depth[reader_id].load(Relaxed) != 0 {
            return Err(ShmRingError::LoanOutstanding { reader_id });
        }
        let hdr = self.hdr();
        // Acquire: synchronizes with the producer's Release publish; the
        // slot bytes for every index < the loaded value are visible below.
        let w = hdr.write_idx(Acquire);
        // Acquire on our own cursor: harmless (we are its only writer) but
        // keeps the index protocol uniformly documented.
        let r = hdr.read_idx(reader_id, Acquire);
        if r == w {
            return Ok(None);
        }

        let slot = self.slot_ptr(r);
        // SAFETY: `slot` is in-bounds and aligned (see `slot_ptr`). The
        // backpressure protocol guarantees the producer cannot have
        // overwritten the slot under OUR cursor: overwriting slot `r`
        // requires ALL cursors (including ours, still at `r`) to be past it.
        // The producer's Acquire min-read load saw `r` (or less) when it
        // pushed anything up to `w`, so this volatile read races with no
        // write.
        let value: T = unsafe { std::ptr::read_volatile(slot) };

        // Release: publishes "this reader is done with index r" to the
        // producer's Acquire min-read scan (reclaim edge, module docs).
        hdr.set_read_idx(reader_id, r + 1, Release);
        Ok(Some(value))
    }

    /// Non-consuming pointer to this reader's next message, if any.
    ///
    /// # Validity window
    ///
    /// The pointer is valid to *read* (as `&*ptr`) from immediately after
    /// this call until this reader's next [`Self::try_pop`] or
    /// [`Self::peek`]. The producer may overwrite the slot only after *all*
    /// readers advance past it, so the window for a slow reader is generous
    /// — but do not cache the pointer across pops. Intended for reading
    /// several fields of one message before deciding to advance; consumers
    /// that want an owned copy should just use [`Self::try_pop`].
    pub fn peek(&self, reader_id: usize) -> Result<Option<*const T>, ShmRingError> {
        self.check_reader(reader_id)?;
        let hdr = self.hdr();
        let w = hdr.write_idx(Acquire);
        let r = hdr.read_idx(reader_id, Acquire);
        if r == w {
            return Ok(None);
        }
        // SAFETY: same in-bounds/alignment/no-clobber argument as try_pop;
        // the bytes stay valid for this reader until it advances its cursor.
        // No dereference happens here — the raw pointer is the return value.
        Ok(Some(self.slot_ptr(r) as *const T))
    }

    /// Number of reader cursors (always [`MAX_READERS`] in v1).
    pub fn reader_count(&self) -> usize {
        self.hdr().num_readers(Relaxed)
    }

    /// Messages available to `reader_id` right now (`write_idx - read_idx`).
    pub fn len(&self, reader_id: usize) -> Result<u64, ShmRingError> {
        self.check_reader(reader_id)?;
        let hdr = self.hdr();
        let w = hdr.write_idx(Acquire);
        let r = hdr.read_idx(reader_id, Acquire);
        // Counters are monotone and r <= w is an invariant of the protocol
        // (pop advances r only up to w); wrapping_sub keeps release-mode
        // builds free of an overflow panic even on absurd/corrupt files.
        Ok(w.wrapping_sub(r))
    }

    /// `true` when `reader_id` has consumed every published message.
    pub fn is_empty(&self, reader_id: usize) -> Result<bool, ShmRingError> {
        Ok(self.len(reader_id)? == 0)
    }

    /// Total successful pushes since creation (diagnostic).
    pub fn total_written(&self) -> u64 {
        self.hdr().total_written(Acquire)
    }

    /// Lag of the slowest reader behind the producer (`write_idx -
    /// min(read_indices)`); the value backpressure is computed against.
    pub fn slowest_lag(&self) -> u64 {
        let hdr = self.hdr();
        let num_readers = hdr.num_readers(Acquire);
        hdr.write_idx(Acquire)
            .wrapping_sub(hdr.slowest_read_idx(num_readers, Acquire))
    }

    /// Number of slots (power of two).
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Path of the backing file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Whether `MADV_HUGEPAGE` was accepted for this mapping at construction.
    ///
    /// `true` only when the mapping is at least 2 MiB and the kernel accepted
    /// the advice; `false` for smaller rings and whenever THP is unavailable
    /// (disabled host policy, unsupported platform, refused advice). The
    /// advice is best-effort by contract (HUGEPAGES-STANDARD HP-3): the ring
    /// is fully functional on 4 KiB pages and this flag is a diagnostic, not
    /// a gate. On a regular-file backing the advice can be accepted yet have
    /// no effect; THP backs shmem/tmpfs mappings only (HP-6).
    pub fn thp_advised(&self) -> bool {
        self.thp_advised
    }

    pub(crate) fn check_reader(&self, reader_id: usize) -> Result<(), ShmRingError> {
        let num_readers = self.hdr().num_readers(Acquire);
        if reader_id >= num_readers {
            return Err(ShmRingError::InvalidReaderId {
                id: reader_id,
                max: num_readers - 1,
            });
        }
        Ok(())
    }
}

impl<T: Copy + FromBytes + Immutable> fmt::Debug for SpmcRingBuffer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpmcRingBuffer")
            .field("path", &self.path)
            .field("capacity", &self.capacity)
            .field("thp_advised", &self.thp_advised)
            .field("write_idx", &self.hdr().write_idx(Acquire))
            .field("total_written", &self.hdr().total_written(Acquire))
            .finish()
    }
}
