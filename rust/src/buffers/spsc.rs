//! Single-producer, single-consumer byte buffers with record-banked publication.
//!
//! Frames contain a four-byte native-endian length and a contiguous payload.
//! A publication bank certifies the entire prefix up to its byte end. The
//! reader releases space one segment at a time.

use std::cell::UnsafeCell;
use std::ptr;
use std::slice;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};

const HEADER: usize = size_of::<u32>();
const OPEN: u32 = u32::MAX;

#[repr(align(64))]
struct CacheLine<T>(T);

struct Segment<const BANKS: usize> {
    published: [CacheLine<AtomicU32>; BANKS],
    sealed_end: CacheLine<AtomicU32>,
}

struct Shared<const CAPACITY: usize, const SEGMENTS: usize, const BANKS: usize> {
    segments: [Segment<BANKS>; SEGMENTS],
    reader_segment: CacheLine<AtomicUsize>,
    bytes: CacheLine<UnsafeCell<[u8; CAPACITY]>>,
}

// SAFETY: the endpoints have sole ownership of their respective positions.
// The writer touches only unpublished bytes of a segment until it release-
// publishes their end. The reader acquires a published end before borrowing
// the bytes, and releases its old segment after the borrow ends. The writer
// acquires that release before reusing the segment.
unsafe impl<const C: usize, const S: usize, const B: usize> Sync for Shared<C, S, B> {}

impl<const C: usize, const S: usize, const B: usize> Shared<C, S, B> {
    fn new() -> Arc<Self> {
        let mut allocation = Arc::<Self>::new_uninit();
        // SAFETY: all fields are arrays of bytes or unsigned atomics, or
        // transparent cells/padding around them. An all-zero representation is
        // valid for every field. Initialize directly on the heap, including
        // the arena, so the fill callback can always receive a valid &mut [u8].
        let shared = unsafe {
            Arc::get_mut(&mut allocation)
                .unwrap()
                .as_mut_ptr()
                .write_bytes(0, 1);
            allocation.assume_init()
        };
        for segment in &shared.segments {
            segment.sealed_end.0.store(OPEN, Ordering::Relaxed);
        }
        shared
    }

    fn segment_bases(&self, sequence: usize) -> Bases<B> {
        let physical = sequence & (S - 1);
        Bases {
            // CAPACITY is divisible by SEGMENTS and physical is in 0..SEGMENTS.
            bytes: self
                .bytes
                .0
                .get()
                .cast::<u8>()
                .wrapping_add(physical * (C / S)),
            metadata: &self.segments[physical],
        }
    }
}

#[derive(Clone, Copy)]
struct Bases<const BANKS: usize> {
    bytes: *mut u8,
    metadata: *const Segment<BANKS>,
}

// SAFETY: private addresses always point into the endpoint's Arc-owned, stable
// allocation. Moving the endpoint between threads transfers its exclusive role.
unsafe impl<const B: usize> Send for Bases<B> {}

struct Position<const BANKS: usize, const CACHED_BASES: usize> {
    segment: usize,
    offset: u32,
    ordinal: u32,
    // Zero elements in the computed-address variant, one in the cached variant.
    bases: [Bases<BANKS>; CACHED_BASES],
}

impl<const B: usize, const K: usize> Position<B, K> {
    fn new<const C: usize, const S: usize>(shared: &Shared<C, S, B>, segment: usize) -> Self {
        Self {
            segment,
            offset: 0,
            ordinal: 0,
            bases: std::array::from_fn(|_| shared.segment_bases(segment)),
        }
    }

    fn current<'a, const C: usize, const S: usize>(
        &self,
        shared: &'a Shared<C, S, B>,
    ) -> (*mut u8, &'a Segment<B>) {
        let bases = self
            .bases
            .first()
            .copied()
            .unwrap_or_else(|| shared.segment_bases(self.segment));
        // SAFETY: this position and the Arc-owning endpoint change segments
        // together. metadata remains allocated and contains only atomics.
        (bases.bytes, unsafe { &*bases.metadata })
    }

    fn bank<const RECORDS_PER_BANK: usize>(&self) -> usize {
        (self.ordinal as usize / RECORDS_PER_BANK) & (B - 1)
    }

    fn finish(&mut self, end: u32) {
        self.offset = end;
        if B > 1 {
            // Even an empty frame occupies four bytes within this segment.
            self.ordinal += 1;
        }
    }
}

/// Computes the payload and metadata addresses from the current segment number.
pub type RecordBankedSpscByteRing<
    const CAPACITY: usize,
    const SEGMENTS: usize,
    const RECORDS_PER_BANK: usize = 8,
    const BANKS: usize = 8,
> = SpscByteRing<CAPACITY, SEGMENTS, RECORDS_PER_BANK, BANKS, 0>;

/// Caches the two current segment addresses per endpoint until the next handoff.
pub type CachedRecordBankedSpscByteRing<
    const CAPACITY: usize,
    const SEGMENTS: usize,
    const RECORDS_PER_BANK: usize = 8,
    const BANKS: usize = 8,
> = SpscByteRing<CAPACITY, SEGMENTS, RECORDS_PER_BANK, BANKS, 1>;

#[doc(hidden)]
pub enum SpscByteRing<
    const CAPACITY: usize,
    const SEGMENTS: usize,
    const RECORDS_PER_BANK: usize,
    const BANKS: usize,
    const CACHE: usize,
> {}

impl<const C: usize, const S: usize, const G: usize, const B: usize, const K: usize>
    SpscByteRing<C, S, G, B, K>
{
    const VALID_GEOMETRY: () = {
        assert!(S >= 2 && S.is_power_of_two() && C.is_multiple_of(S));
        assert!(G.is_power_of_two() && B.is_power_of_two());
        assert!(C / S >= HEADER && C / S < OPEN as usize && K <= 1);
    };

    /// Payload bytes that fit in an empty segment, excluding the length field.
    pub const MAX_RECORD_SIZE: usize = {
        let () = Self::VALID_GEOMETRY;
        C / S - HEADER
    };

    /// Creates an empty ring. Each endpoint belongs to one thread at a time.
    pub fn create() -> (Writer<C, S, G, B, K>, Reader<C, S, G, B, K>) {
        let () = Self::VALID_GEOMETRY;
        let shared = Shared::new();
        let writer = Writer {
            position: Position::new(&shared, 0),
            segment_limit: S,
            shared: Arc::clone(&shared),
        };
        let reader = Reader {
            position: Position::new(&shared, 0),
            readable_end: 0,
            shared,
        };
        (writer, reader)
    }
}

/// The sole writer of a record-banked byte buffer.
#[repr(align(64))]
pub struct Writer<const C: usize, const S: usize, const G: usize, const B: usize, const K: usize> {
    shared: Arc<Shared<C, S, B>>,
    position: Position<B, K>,
    segment_limit: usize,
}

impl<const C: usize, const S: usize, const G: usize, const B: usize, const K: usize>
    Writer<C, S, G, B, K>
{
    fn advance_segment(&mut self) -> bool {
        let next = self.position.segment.wrapping_add(1);
        if next == self.segment_limit {
            self.segment_limit = self
                .shared
                .reader_segment
                .0
                .load(Ordering::Acquire)
                .wrapping_add(S);
            if next == self.segment_limit {
                return false;
            }
        }
        let successor = &self.shared.segments[next & (S - 1)];
        for bank in &successor.published {
            bank.0.store(0, Ordering::Relaxed);
        }
        successor.sealed_end.0.store(OPEN, Ordering::Relaxed);
        self.shared.segments[self.position.segment & (S - 1)]
            .sealed_end
            .0
            .store(self.position.offset, Ordering::Release);
        self.position = Position::new(&self.shared, next);
        true
    }

    /// Copies one record into the ring; returns false when it cannot fit yet
    /// or its length exceeds the maximum.
    pub fn try_write(&mut self, bytes: &[u8]) -> bool {
        self.try_write_with(bytes.len(), |out| out.copy_from_slice(bytes))
    }

    /// Calls `fill` once with the unpublished payload and publishes on return.
    /// A failed attempt skips the callback. A panic leaves the record unpublished.
    /// Payload bytes are initialized but may retain contents from an earlier lap.
    pub fn try_write_with(&mut self, size: usize, fill: impl FnOnce(&mut [u8])) -> bool {
        if size > SpscByteRing::<C, S, G, B, K>::MAX_RECORD_SIZE {
            return false;
        }
        let footprint = HEADER + size;
        if footprint > C / S - self.position.offset as usize && !self.advance_segment() {
            return false;
        }
        let (base, segment) = self.position.current(&self.shared);
        let bank = self.position.bank::<G>();
        // SAFETY: the complete frame fits within the selected segment and lies
        // beyond every published end. No reader can access it until the store
        // below. Construct a mutable slice covering this payload alone.
        unsafe {
            let header = base.add(self.position.offset as usize);
            header.cast::<u32>().write_unaligned(size as u32);
            fill(slice::from_raw_parts_mut(header.add(HEADER), size));
        }
        let end = self.position.offset + footprint as u32;
        self.position.finish(end);
        segment.published[bank].0.store(end, Ordering::Release);
        true
    }
}

/// The sole reader of a record-banked byte buffer.
#[repr(align(64))]
pub struct Reader<const C: usize, const S: usize, const G: usize, const B: usize, const K: usize> {
    shared: Arc<Shared<C, S, B>>,
    position: Position<B, K>,
    readable_end: u32,
}

impl<const C: usize, const S: usize, const G: usize, const B: usize, const K: usize>
    Reader<C, S, G, B, K>
{
    fn refresh(&mut self) -> bool {
        let (_, segment) = self.position.current(&self.shared);
        let end = segment.published[self.position.bank::<G>()]
            .0
            .load(Ordering::Acquire);
        if end > self.position.offset {
            self.readable_end = end;
            return true;
        }
        let sealed = segment.sealed_end.0.load(Ordering::Acquire);
        if sealed == OPEN {
            return false;
        }
        if self.position.offset < sealed {
            self.readable_end = sealed;
            return true;
        }
        let next = self.position.segment.wrapping_add(1);
        self.shared.reader_segment.0.store(next, Ordering::Release);
        self.position = Position::new(&self.shared, next);
        let (_, successor) = self.position.current(&self.shared);
        let seal = successor.sealed_end.0.load(Ordering::Acquire);
        self.readable_end = if seal == OPEN {
            successor.published[0].0.load(Ordering::Acquire)
        } else {
            seal
        };
        self.readable_end != 0
    }

    /// Borrows the next payload for `consume`. Returns false when empty. If
    /// the callback panics, the same record is available on the next attempt.
    pub fn try_consume(&mut self, consume: impl FnOnce(&[u8])) -> bool {
        if self.position.offset == self.readable_end && !self.refresh() {
            return false;
        }
        let (base, _) = self.position.current(&self.shared);
        // SAFETY: an acquired end or seal certifies complete, initialized frames
        // through readable_end. The writer cannot reuse this segment until the
        // reader crosses it on a later call, after this borrow ends.
        let length = unsafe {
            let header = base.add(self.position.offset as usize);
            let length = ptr::read_unaligned(header.cast::<u32>());
            debug_assert!(
                HEADER + length as usize <= (self.readable_end - self.position.offset) as usize
            );
            consume(slice::from_raw_parts(header.add(HEADER), length as usize));
            length
        };
        self.position
            .finish(self.position.offset + HEADER as u32 + length);
        true
    }
}
