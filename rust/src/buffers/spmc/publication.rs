use super::arena::{HEADER, load_header, store_header};
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};

#[repr(align(64))]
pub struct CacheLine<T>(pub T);

pub enum Frame {
    Empty,
    Sealed,
    Ready(usize),
}

/// Framing and publication operations for one segment.
///
/// # Safety
/// `join` and `next_offset` must yield genuine frame boundaries. `observe`
/// can return `Ready(len)` only after acquiring the writer's publication of
/// those initialized bytes; a seal must acquire the opened successor. The
/// engine relies on these guarantees when forming a payload slice.
pub unsafe trait Publication: Default {
    type WriterCursor: Default;
    type ReaderCursor: Default;

    fn segment_stride(logical_size: usize) -> usize;
    fn next_offset(offset: usize, len: usize) -> usize;
    /// # Safety
    /// The writer owns a closed, unpinned segment at `base`.
    unsafe fn reset(&self, base: *mut u8);
    /// # Safety
    /// `offset` is the open frontier, and the successor has been reset and opened.
    unsafe fn seal(&self, base: *mut u8, offset: usize);
    /// # Safety
    /// Called by the sole writer at the unpublished frontier after filling the
    /// bounded record; `next` is its end computed by this policy.
    unsafe fn publish(
        &self,
        base: *mut u8,
        offset: usize,
        len: usize,
        next: usize,
        cursor: &mut Self::WriterCursor,
    );
    /// # Safety
    /// `base` belongs to the incarnation just pinned by the subscribing reader.
    unsafe fn join(&self, base: *mut u8) -> (usize, Self::ReaderCursor);
    /// # Safety
    /// The caller pins this segment; offset and cursor describe its next record.
    unsafe fn observe(
        &self,
        base: *mut u8,
        offset: usize,
        cursor: &mut Self::ReaderCursor,
    ) -> Frame;
    fn consumed(cursor: &mut Self::ReaderCursor, len: usize);
}

#[derive(Default)]
pub struct InlineHeader;

// SAFETY: a release-published nonzero length certifies exactly one frame.
// Successive headers are initialized before that release. A reader follows
// the resulting chain of aligned boundaries under a pin.
unsafe impl Publication for InlineHeader {
    type WriterCursor = ();
    type ReaderCursor = ();

    #[inline]
    fn segment_stride(logical_size: usize) -> usize {
        // Even an exact-fit record has a next empty/sealed header outside the
        // logical capacity. Each new segment starts on a separate cache line.
        let bytes = logical_size
            .next_multiple_of(HEADER)
            .checked_add(HEADER)
            .unwrap();
        bytes
            .checked_next_multiple_of(64)
            .expect("segment size overflow")
    }

    fn next_offset(offset: usize, len: usize) -> usize {
        offset + HEADER + len.next_multiple_of(HEADER)
    }

    #[inline]
    unsafe fn reset(&self, base: *mut u8) {
        // SAFETY: the successor is closed, with no pins, before initialization.
        unsafe { store_header(base, 0, 0, Relaxed) };
    }

    #[inline]
    unsafe fn seal(&self, base: *mut u8, offset: usize) {
        // SAFETY: the frontier is an initialized header, including at exact fit.
        unsafe { store_header(base, offset, u32::MAX, Release) };
    }

    #[inline]
    unsafe fn publish(&self, base: *mut u8, offset: usize, len: usize, next: usize, _: &mut ()) {
        // SAFETY: readers can reach next only after acquiring this frame. Clear
        // old payload at next before exposing its address via the current length.
        unsafe {
            store_header(base, next, 0, Relaxed);
            store_header(base, offset, len as u32 + 1, Release);
        }
    }

    unsafe fn join(&self, base: *mut u8) -> (usize, ()) {
        let mut offset = 0;
        // SAFETY: registration holds the segment pin. Each acquired predecessor
        // establishes the next initialized header at the computed frame end.
        while let Frame::Ready(len) = unsafe { self.observe(base, offset, &mut ()) } {
            offset = Self::next_offset(offset, len);
        }
        (offset, ())
    }

    #[inline]
    unsafe fn observe(&self, base: *mut u8, offset: usize, _: &mut ()) -> Frame {
        // SAFETY: the acquired pin or the preceding publication establishes
        // initialization of the header at this aligned offset.
        match unsafe { load_header(base, offset) } {
            0 => Frame::Empty,
            u32::MAX => Frame::Sealed,
            n => Frame::Ready((n - 1) as usize),
        }
    }

    fn consumed(_: &mut (), _: usize) {}
}

pub struct SizeWeighted {
    banks: [CacheLine<AtomicU32>; 8],
    sealed_end: CacheLine<AtomicU32>,
}

impl Default for SizeWeighted {
    fn default() -> Self {
        Self {
            banks: std::array::from_fn(|_| CacheLine(AtomicU32::new(0))),
            sealed_end: CacheLine(AtomicU32::new(u32::MAX)),
        }
    }
}

#[derive(Default)]
pub struct BankCursor {
    phase: u32,
    readable_end: usize,
}

impl SizeWeighted {
    fn bank(&self, phase: u32) -> &AtomicU32 {
        &self.banks[((phase / 8) & 7) as usize].0
    }

    fn weight(len: usize) -> u32 {
        if len >= 128 - HEADER { 4 } else { 1 }
    }

    // SAFETY: caller acquired an end covering this immutable header and holds a pin.
    unsafe fn length(base: *mut u8, offset: usize) -> usize {
        unsafe { base.add(offset).cast::<u32>().read_unaligned() as usize }
    }
}

// SAFETY: bank and seal releases certify whole immutable frame prefixes.
// Both ends advance by the same packed frame length and bank weight.
unsafe impl Publication for SizeWeighted {
    type WriterCursor = u32;
    type ReaderCursor = BankCursor;

    #[inline]
    fn segment_stride(logical_size: usize) -> usize {
        logical_size
    }

    fn next_offset(offset: usize, len: usize) -> usize {
        offset + HEADER + len
    }

    #[inline]
    unsafe fn reset(&self, _: *mut u8) {
        for bank in &self.banks {
            bank.0.store(0, Relaxed);
        }
        self.sealed_end.0.store(u32::MAX, Relaxed);
    }

    #[inline]
    unsafe fn seal(&self, _: *mut u8, offset: usize) {
        self.sealed_end.0.store(offset as u32, Release);
    }

    #[inline]
    unsafe fn publish(
        &self,
        base: *mut u8,
        offset: usize,
        len: usize,
        next: usize,
        phase: &mut u32,
    ) {
        // SAFETY: the sole writer owns this unpublished header. The four bytes
        // can straddle a word boundary because records are tightly packed.
        unsafe { base.add(offset).cast::<u32>().write_unaligned(len as u32) };
        self.bank(*phase).store(next as u32, Release);
        *phase += Self::weight(len);
    }

    unsafe fn join(&self, base: *mut u8) -> (usize, BankCursor) {
        let end = self
            .banks
            .iter()
            .map(|bank| bank.0.load(Acquire))
            .max()
            .unwrap() as usize;
        let mut offset = 0;
        let mut phase = 0;
        while offset < end {
            // SAFETY: the acquired end covers the entire prefix and registration holds a pin.
            let len = unsafe { Self::length(base, offset) };
            offset = Self::next_offset(offset, len);
            phase += Self::weight(len);
        }
        (
            end,
            BankCursor {
                phase,
                readable_end: end,
            },
        )
    }

    #[inline]
    unsafe fn observe(&self, base: *mut u8, offset: usize, cursor: &mut BankCursor) -> Frame {
        if offset == cursor.readable_end {
            let end = self.bank(cursor.phase).load(Acquire) as usize;
            if end > offset {
                cursor.readable_end = end;
            } else {
                let sealed_end = self.sealed_end.0.load(Acquire);
                if sealed_end == u32::MAX {
                    return Frame::Empty;
                }
                if sealed_end as usize == offset {
                    return Frame::Sealed;
                }
                cursor.readable_end = sealed_end as usize;
            }
        }
        // SAFETY: cached end > offset, certified by a bank or the final seal.
        Frame::Ready(unsafe { Self::length(base, offset) })
    }

    fn consumed(cursor: &mut BankCursor, len: usize) {
        cursor.phase += Self::weight(len);
    }
}
