use std::cell::UnsafeCell;
use std::sync::atomic::AtomicU32;

#[repr(C, align(64))]
struct Bytes(UnsafeCell<[u8; 64]>);

pub(super) struct Arena {
    lines: Box<[Bytes]>,
}

// SAFETY: The sole writer owns all unpublished bytes. Acquiring a published
// frame and pinning its segment protect a shared payload borrow from reuse.
// Only inline header words are polled concurrently, using same-size atomics.
unsafe impl Sync for Arena {}

impl Arena {
    pub(super) fn new(size: usize) -> Self {
        Self {
            lines: (0..size.div_ceil(64))
                .map(|_| Bytes(UnsafeCell::new([0; 64])))
                .collect(),
        }
    }

    pub(super) fn segment(&self, start: usize) -> *mut u8 {
        // Bytes is exactly 64 bytes with no padding. Derive the pointer from
        // the slice allocation, preserving provenance across cache lines. All
        // underlying bytes are in UnsafeCells. No whole-arena &mut is created.
        self.lines
            .as_ptr()
            .cast::<u8>()
            .cast_mut()
            .wrapping_add(start)
    }
}

pub(super) const HEADER: usize = size_of::<u32>();
const _: () = assert!(HEADER.is_multiple_of(align_of::<AtomicU32>()));

// SAFETY required from all callers: base is the start of a pinned or
// writer-owned segment, and offset points to a valid initialized aligned word.
// All overlapping accesses are atomic while a header can be observed by readers.
#[inline]
pub(super) unsafe fn load_header(base: *mut u8, offset: usize) -> u32 {
    unsafe { AtomicU32::from_ptr(base.add(offset).cast()) }
        .load(std::sync::atomic::Ordering::Acquire)
}

#[inline]
pub(super) unsafe fn store_header(
    base: *mut u8,
    offset: usize,
    value: u32,
    order: std::sync::atomic::Ordering,
) {
    unsafe { AtomicU32::from_ptr(base.add(offset).cast()) }.store(value, order);
}
