//! v2 header layout tests (run with `--features layout-v2`).
//!
//! Covers: the v2 roundtrip across independent handles and readers, v1 files
//! staying fully usable under the feature, default creation still writing
//! byte-identical v1, and the documented failure modes of a version word
//! claiming v2. The cacheline separation itself is machine-checked by the
//! `offset_of!` assertions in `src/header.rs`; these tests exercise the
//! dispatch that consumes those offsets.

#![cfg(feature = "layout-v2")]
// Test code: unwrap/expect are the idiomatic way to assert outcomes.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use shm_rings::{
    ShmRingError, SpmcRingBuffer, HEADER_SIZE, HEADER_SIZE_V2, MAGIC, MAX_READERS, VERSION,
    VERSION_V2,
};

type U64Ring = SpmcRingBuffer<u64>;

/// Reads the version word every layout keeps at offset 8.
fn version_on_disk(path: &Path) -> u32 {
    let mut f = OpenOptions::new().read(true).open(path).unwrap();
    let mut buf = [0u8; 4];
    f.seek(SeekFrom::Start(8)).unwrap();
    f.read_exact(&mut buf).unwrap();
    u32::from_ne_bytes(buf)
}

#[test]
fn v2_roundtrip_across_handles_and_readers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v2.ring");
    let mut prod = U64Ring::create_new_with_readers_v2(&path, 8, 2).unwrap();
    assert_eq!(version_on_disk(&path), VERSION_V2);
    assert_eq!(prod.reader_count(), 2);

    let cons = U64Ring::open_existing(&path).unwrap();
    for i in 0..8u64 {
        assert!(prod.try_push(&(i * 3)), "push {i} within capacity");
    }
    // Broadcast semantics: each reader walks the whole stream.
    for r in 0..2 {
        for i in 0..8u64 {
            assert_eq!(cons.try_pop(r).unwrap(), Some(i * 3));
        }
        assert_eq!(cons.try_pop(r).unwrap(), None);
    }
    assert_eq!(prod.total_written(), 8);
    assert_eq!(cons.total_written(), 8);
}

#[test]
fn v2_backpressure_tracks_slowest_reader() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v2-bp.ring");
    let mut prod = U64Ring::create_new_with_readers_v2(&path, 2, 2).unwrap();
    let cons = U64Ring::open_existing(&path).unwrap();

    assert!(prod.try_push(&1));
    assert!(prod.try_push(&2));
    assert!(!prod.try_push(&3), "capacity reached");

    // Reader 0 advances; reader 1 still pins the ring.
    assert_eq!(cons.try_pop(0).unwrap(), Some(1));
    assert!(!prod.try_push(&3), "reader 1 has not advanced");

    assert_eq!(cons.try_pop(1).unwrap(), Some(1));
    assert!(prod.try_push(&3), "both readers advanced");
}

#[test]
fn v2_loan_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v2-loan.ring");
    let mut prod = U64Ring::create_new_with_readers_v2(&path, 4, 1).unwrap();
    assert!(prod.try_push(&7));
    let cons = U64Ring::open_existing(&path).unwrap();

    let mut loan = cons.claim(0).unwrap().expect("one published message");
    assert_eq!(loan.index(), 0);
    assert_eq!(*loan, 7);
    loan.commit().unwrap();
    assert_eq!(cons.try_pop(0).unwrap(), None, "loan consumed the message");
}

#[test]
fn v2_threaded_producer_consumer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v2-threaded.ring");
    let mut prod = U64Ring::create_new_with_readers_v2(&path, 64, 1).unwrap();
    let cons = U64Ring::open_existing(&path).unwrap();

    const N: u64 = 1000;
    let consumer = std::thread::spawn(move || {
        let mut out = Vec::with_capacity(N as usize);
        while out.len() < N as usize {
            if let Some(v) = cons.try_pop(0).unwrap() {
                out.push(v);
            } else {
                std::hint::spin_loop();
            }
        }
        out
    });
    for i in 0..N {
        while !prod.try_push(&i) {
            std::hint::spin_loop();
        }
    }
    let got = consumer.join().unwrap();
    assert_eq!(got, (0..N).collect::<Vec<_>>());
}

#[test]
fn default_create_stays_v1_under_the_feature() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("still-v1.ring");
    let mut ring = U64Ring::create_new(&path, 8).unwrap();
    assert!(ring.try_push(&1));

    assert_eq!(version_on_disk(&path), VERSION);
    // v1 layout: 256-byte header plus 8 slots of u64.
    assert_eq!(
        std::fs::metadata(&path).unwrap().len(),
        (HEADER_SIZE + 8 * 8) as u64
    );
}

#[test]
fn v1_ring_fully_usable_under_v2_build() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v1.ring");
    let mut prod = U64Ring::create_new_with_readers(&path, 8, 1).unwrap();
    let cons = U64Ring::open_existing(&path).unwrap();

    assert!(prod.try_push(&5));
    assert_eq!(cons.try_pop(0).unwrap(), Some(5));
    assert_eq!(version_on_disk(&path), VERSION, "v1 bytes untouched");
}

#[test]
fn v2_slots_start_after_the_704_byte_header() {
    assert_eq!(HEADER_SIZE_V2, 704);
    assert_eq!(HEADER_SIZE_V2 % 64, 0, "slot data stays 64-byte aligned");

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v2-slot.ring");
    let mut ring = U64Ring::create_new_with_readers_v2(&path, 4, 1).unwrap();
    assert!(ring.try_push(&0xABCD_1234_5678_9ABC));

    let mut f = OpenOptions::new().read(true).open(&path).unwrap();
    let mut buf = [0u8; 8];
    f.seek(SeekFrom::Start(HEADER_SIZE_V2 as u64)).unwrap();
    f.read_exact(&mut buf).unwrap();
    assert_eq!(u64::from_ne_bytes(buf), 0xABCD_1234_5678_9ABC);
}

#[test]
fn v2_capacity_mask_lives_at_offset_16() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v2-mask.ring");
    drop(U64Ring::create_new_v2(&path, 8).unwrap());

    let mut f = OpenOptions::new().write(true).open(&path).unwrap();
    f.seek(SeekFrom::Start(16)).unwrap();
    f.write_all(&0u64.to_ne_bytes()).unwrap();
    f.sync_all().unwrap();
    drop(f);

    match U64Ring::open_existing(&path) {
        Err(ShmRingError::HeaderCorruption { field, .. }) => {
            assert_eq!(field, "capacity_mask");
        }
        other => panic!("expected HeaderCorruption(capacity_mask), got {other:?}"),
    }
}

#[test]
fn v2_version_word_on_short_file_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v2-short.ring");
    drop(U64Ring::create_new(&path, 8).unwrap());

    // Claim v2 in a v1-sized file: detection selects v2, then the v2 header
    // floor rejects the truncation instead of reading past the mapping.
    let mut f = OpenOptions::new().write(true).open(&path).unwrap();
    f.seek(SeekFrom::Start(8)).unwrap();
    f.write_all(&VERSION_V2.to_ne_bytes()).unwrap();
    f.sync_all().unwrap();
    drop(f);

    match U64Ring::open_existing(&path) {
        Err(ShmRingError::FileTooShort { expected, got }) => {
            assert_eq!(expected, HEADER_SIZE_V2 as u64);
            assert_eq!(got, (HEADER_SIZE + 8 * 8) as u64);
        }
        other => panic!("expected FileTooShort, got {other:?}"),
    }
}

#[test]
fn v2_magic_corruption_detected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v2-magic.ring");
    drop(U64Ring::create_new_v2(&path, 8).unwrap());

    let mut f = OpenOptions::new().write(true).open(&path).unwrap();
    f.seek(SeekFrom::Start(0)).unwrap();
    f.write_all(&[0xDE; 8]).unwrap();
    f.sync_all().unwrap();
    drop(f);

    match U64Ring::open_existing(&path) {
        Err(ShmRingError::HeaderCorruption {
            field,
            expected,
            got,
        }) => {
            assert_eq!(field, "magic");
            assert_eq!(expected, MAGIC);
            assert_ne!(got, MAGIC);
        }
        other => panic!("expected HeaderCorruption(magic), got {other:?}"),
    }
}

#[test]
fn v2_create_provisions_all_readers_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v2-default-readers.ring");
    let ring = U64Ring::create_new_v2(&path, 8).unwrap();
    assert_eq!(ring.reader_count(), MAX_READERS);
}
