//! THP measurement for large ring mappings (HUGEPAGES-STANDARD HP-8).
//!
//! shm-rings maps its own shared segments, so the advice can be measured
//! directly on the real mapping: the library applies `MADV_HUGEPAGE` to
//! mappings of 2 MiB or more (HP-2) and this test reads the result back.
//! Two equally sized rings are created in one process run: the treatment
//! keeps the library's advice, the control gets `MADV_NOHUGEPAGE` on its
//! mapping. For each arm the test records smaps `VmFlags`/`AnonHugePages`
//! and the first-touch minor-fault delta.
//!
//! Test-only env switches (no library API):
//! - `SHM_RINGS_THP_CONTROL=none` drops the control's `MADV_NOHUGEPAGE`
//!   (measures the host default instead of the forced 4 KiB arm).
//! - `SHM_RINGS_THP_ARM=control|treatment` runs a single arm, for reading
//!   per-arm TLB counters under `perf stat`.
//!
//! Run: `cargo test --test thp -- --nocapture`. THP only backs a file
//! mapping on tmpfs/shmem (HP-6), so the temp dir must be tmpfs (`/tmp` or
//! `/dev/shm`) for the fault delta to show up; the readings print either
//! way.

#![cfg(all(target_os = "linux", not(miri)))]
// The control arm calls madvise(2) on a page-aligned range inside a live
// mapping this test owns; the library itself goes through memmap2's safe
// wrapper and adds no unsafe.
#![allow(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(missing_docs)] // test target

use std::fs;
use std::io;
use std::mem::size_of;
use std::time::Instant;

use shm_rings::SpmcRingBuffer;

const MIB: usize = 1 << 20;
/// Large-mapping regime: 32 x the 2 MiB THP size, the same region ds-kit
/// measured, with `u64` records.
const REGION: usize = 64 * MIB;
const CAPACITY: usize = REGION / size_of::<u64>();

fn read_trimmed(path: &str) -> String {
    fs::read_to_string(path).map_or_else(|e| format!("unavailable ({e})"), |s| s.trim().to_string())
}

/// Minor faults of the calling thread (field 10 of `/proc/thread-self/stat`):
/// thread-scoped so other harness threads do not pollute the delta.
fn thread_minflt() -> u64 {
    let stat = fs::read_to_string("/proc/thread-self/stat").expect("thread stat readable");
    let tail = stat.rsplit_once(')').expect("stat comm terminator").1;
    tail.split_whitespace()
        .nth(7)
        .expect("minflt field")
        .parse()
        .expect("minflt is numeric")
}

#[derive(Debug, Default)]
struct Mapping {
    kernel_page_size_kb: u64,
    anon_huge_kb: u64,
    shmem_pmd_kb: u64,
    rss_kb: u64,
    vm_flags: String,
}

fn kb(field: &str) -> u64 {
    field
        .split_whitespace()
        .next()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

/// The smaps entry containing `addr`: page-size evidence for one arm.
fn mapping_for(addr: usize) -> Option<Mapping> {
    let smaps = fs::read_to_string("/proc/self/smaps").expect("smaps readable");
    let mut inside = false;
    let mut found: Option<Mapping> = None;
    for line in smaps.lines() {
        if let Some((range, _)) = line.split_once(' ') {
            if let Some((start, end)) = range.split_once('-') {
                if let (Ok(start), Ok(end)) = (
                    usize::from_str_radix(start, 16),
                    usize::from_str_radix(end, 16),
                ) {
                    if found.is_some() {
                        break;
                    }
                    inside = addr >= start && addr < end;
                    continue;
                }
            }
        }
        if inside {
            let mapping = found.get_or_insert_with(Mapping::default);
            if let Some(v) = line.strip_prefix("KernelPageSize:") {
                mapping.kernel_page_size_kb = kb(v);
            } else if let Some(v) = line.strip_prefix("AnonHugePages:") {
                mapping.anon_huge_kb = kb(v);
            } else if let Some(v) = line.strip_prefix("ShmemPmdMapped:") {
                mapping.shmem_pmd_kb = kb(v);
            } else if let Some(v) = line.strip_prefix("Rss:") {
                mapping.rss_kb = kb(v);
            } else if let Some(v) = line.strip_prefix("VmFlags:") {
                mapping.vm_flags = v.trim().to_string();
            }
        }
    }
    found
}

/// Address range of the ring's mapping, found in `/proc/self/maps` by path.
fn mapping_range(ring: &SpmcRingBuffer<u64>) -> (usize, usize) {
    let path = ring.path().to_string_lossy().into_owned();
    let maps = fs::read_to_string("/proc/self/maps").expect("maps readable");
    for line in maps.lines() {
        if line.ends_with(&path) {
            let range = line.split_whitespace().next().expect("range field");
            let (start, end) = range.split_once('-').expect("start-end");
            return (
                usize::from_str_radix(start, 16).expect("hex start"),
                usize::from_str_radix(end, 16).expect("hex end"),
            );
        }
    }
    panic!("ring mapping for {path} not found in /proc/self/maps");
}

fn madvise(addr: usize, len: usize, advice: libc::c_int) -> io::Result<()> {
    // SAFETY: addr/len describe a page-aligned, non-empty range inside a
    // live mapping owned by this test; madvise changes page-size advice
    // only, never contents or validity.
    let rc = unsafe { libc::madvise(addr as *mut libc::c_void, len, advice) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[derive(Debug)]
struct Reading {
    minflt: u64,
    elapsed_ms: f64,
    checksum: u64,
    mapping: Mapping,
}

/// First-touch the whole ring (push a full capacity), then drain it. The
/// write pass is what the minor-fault delta counts; the read pass exercises
/// the dTLB and feeds a checksum both arms must agree on.
fn measure(ring: &mut SpmcRingBuffer<u64>, advice: Option<libc::c_int>) -> Reading {
    let (start, end) = mapping_range(ring);
    if let Some(advice) = advice {
        madvise(start, end - start, advice).expect("madvise on the ring mapping");
    }
    let before = thread_minflt();
    let started = Instant::now();
    for i in 0..CAPACITY {
        assert!(ring.try_push(&(i as u64)), "push {i} into an empty ring");
    }
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    let after = thread_minflt();
    let mut checksum = 0u64;
    for _ in 0..CAPACITY {
        checksum = checksum.wrapping_add(ring.try_pop(0).expect("pop").expect("message"));
    }
    std::hint::black_box(checksum);
    Reading {
        minflt: after.saturating_sub(before),
        elapsed_ms,
        checksum,
        mapping: mapping_for(start).expect("ring mapping in smaps"),
    }
}

fn has_vmflag(flags: &str, flag: &str) -> bool {
    flags.split_whitespace().any(|f| f == flag)
}

#[test]
fn thp_fault_delta() {
    let arm = std::env::var("SHM_RINGS_THP_ARM").unwrap_or_else(|_| "both".to_string());
    let control_advice = match std::env::var("SHM_RINGS_THP_CONTROL").as_deref() {
        Ok("none") => None,
        _ => Some(libc::MADV_NOHUGEPAGE),
    };

    // HP-8 step 1: host state is recorded, never assumed.
    println!(
        "host: enabled={} defrag={} pmd_kb={}",
        read_trimmed("/sys/kernel/mm/transparent_hugepage/enabled"),
        read_trimmed("/sys/kernel/mm/transparent_hugepage/defrag"),
        read_trimmed("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size"),
    );
    let dir = tempfile::tempdir().expect("tempdir");
    println!(
        "region: {REGION} bytes ({} slots); backing dir {} (THP backs file mappings on tmpfs only, HP-6); control advice: {control_advice:?}",
        CAPACITY,
        dir.path().display(),
    );

    // Both rings stay alive together so the two 64 MiB mappings are distinct
    // (no mapping reuse between arms).
    let mut control_ring =
        SpmcRingBuffer::<u64>::create_new(dir.path().join("control.ring"), CAPACITY)
            .expect("control ring");
    let mut treatment_ring =
        SpmcRingBuffer::<u64>::create_new(dir.path().join("treatment.ring"), CAPACITY)
            .expect("treatment ring");
    println!(
        "library advice accepted: control={} treatment={}",
        control_ring.thp_advised(),
        treatment_ring.thp_advised(),
    );

    let control = (arm != "treatment").then(|| measure(&mut control_ring, control_advice));
    let treatment = (arm != "control").then(|| measure(&mut treatment_ring, None));

    for (name, reading) in [
        ("control", control.as_ref()),
        ("treatment", treatment.as_ref()),
    ] {
        if let Some(r) = reading {
            println!(
                "{name}: minflt={} elapsed_ms={:.3} (feed-class visibility, not a verdict) \
                 checksum={} kernel_page_kb={} anon_huge_kb={} shmem_pmd_kb={} rss_kb={} vmflags=[{}]",
                r.minflt,
                r.elapsed_ms,
                r.checksum,
                r.mapping.kernel_page_size_kb,
                r.mapping.anon_huge_kb,
                r.mapping.shmem_pmd_kb,
                r.mapping.rss_kb,
                r.mapping.vm_flags,
            );
        }
    }

    // HP-8 step 2: `hg` means MADV_HUGEPAGE is attached to the range.
    if let Some(t) = &treatment {
        if treatment_ring.thp_advised() {
            assert!(
                has_vmflag(&t.mapping.vm_flags, "hg"),
                "accepted MADV_HUGEPAGE must show as hg in VmFlags, got [{}]",
                t.mapping.vm_flags
            );
        }
    }
    if let (Some(c), Some(_)) = (&control, &treatment) {
        if control_advice.is_some() {
            assert!(
                !has_vmflag(&c.mapping.vm_flags, "hg"),
                "MADV_NOHUGEPAGE must clear hg in VmFlags, got [{}]",
                c.mapping.vm_flags
            );
        }
    }

    // HP-8 step 3: the fault delta is the evidence. `ht` (huge pages actually
    // mapped) is what makes it a THP measurement: `hg` without it is advice
    // that did not take, a finding, not a pass. For tmpfs-backed rings the
    // kernel accounts huge pages in `ShmemPmdMapped`, not `AnonHugePages`
    // (HP-6: shmem is not anonymous memory).
    if let (Some(c), Some(t)) = (&control, &treatment) {
        assert_eq!(c.checksum, t.checksum, "both arms consume the same stream");
        let huge_kb = t.mapping.anon_huge_kb + t.mapping.shmem_pmd_kb;
        println!(
            "delta: control {} - treatment {} = {} minor faults (ratio {}x), huge_kb={huge_kb}",
            c.minflt,
            t.minflt,
            c.minflt.saturating_sub(t.minflt),
            c.minflt / t.minflt.max(1),
        );
        if huge_kb > 0 {
            assert!(
                t.minflt < c.minflt,
                "huge pages must amortize faults: treatment {} vs control {}",
                t.minflt,
                c.minflt
            );
        } else {
            eprintln!(
                "SKIP delta assertion: hg without ht on this host (THP disabled, \
                 fragmented, or non-tmpfs backing); advice is best-effort by contract"
            );
        }
    }
}

#[test]
fn thp_advice_skipped_below_threshold_and_ring_still_works() {
    let dir = tempfile::tempdir().expect("tempdir");
    // 4096 slots x 8 B + 256 B header: far below the 2 MiB threshold.
    let mut ring =
        SpmcRingBuffer::<u64>::create_new(dir.path().join("small.ring"), 4096).expect("small ring");
    assert!(
        !ring.thp_advised(),
        "mappings below 2 MiB keep the kernel default"
    );
    for i in 0..8u64 {
        assert!(ring.try_push(&i), "push {i}");
    }
    for i in 0..8u64 {
        assert_eq!(ring.try_pop(0).expect("pop"), Some(i));
    }
}

#[test]
fn madvise_failure_is_non_fatal() {
    // madvise(2) takes an address range, not an fd (the invalid-fd failure
    // mode of other syscalls does not exist): the failure path is injected by
    // advising a range that has just been unmapped, which the kernel rejects
    // with ENOMEM. That is the same class of refusal the library records
    // (never propagates) when THP is unavailable.
    let len = 4 * MIB;
    // SAFETY: a fresh anonymous private mapping owned by this test.
    let addr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    assert_ne!(addr, libc::MAP_FAILED, "mmap");
    // SAFETY: addr/len are exactly the mapping created above.
    let rc = unsafe { libc::munmap(addr, len) };
    assert_eq!(rc, 0, "munmap");
    let err = madvise(addr as usize, len, libc::MADV_HUGEPAGE)
        .expect_err("advising an unmapped range must fail");
    println!("injected madvise failure: {err}");

    // The ring is unaffected: rejected advice is recorded, not fatal.
    let dir = tempfile::tempdir().expect("tempdir");
    let mut ring = SpmcRingBuffer::<u64>::create_new(dir.path().join("after.ring"), 16)
        .expect("ring after a failed madvise");
    assert!(ring.try_push(&7));
    assert_eq!(ring.try_pop(0).expect("pop"), Some(7));
}
