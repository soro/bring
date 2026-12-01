//! Bounded single-producer, single-consumer queues with immediate publication.
//!
//! Both endpoints cache how far they may advance. Reading the last item of a
//! segment delays the release of that segment until the next read attempt or
//! an explicit `release`. A batch releases all complete segments when its
//! callback returns. The producer reloads this cursor only when it runs out
//! of reusable slots.
//!
//! # Configuration
//!
//! - `T` is a `Copy` payload. Moving endpoints between threads requires `T: Send`.
//! - `N` counts slots. It must be a power of two from 2 through `usize::MAX / 2`.
//! - `SEGMENTS` sets the number of reclamation segments. Choose a power of
//!   two from 2 through `N`, or zero (the default) for `min(4, N)`.
//! - `BLOCK` is the publication block size in items. Choose a power of two
//!   that fits in one segment. Zero (the default) selects the smaller of
//!   64 and the segment size. The banked writer switches banks at block
//!   boundaries. The two-tier writer updates its coarse cursor there for
//!   blocks larger than one. With one-item blocks it uses only the exact cursor.

use super::WriteBatch;
use super::init::InPlaceInit;
use crate::{EndpointTypes, ReaderOf, WriterOf};
use std::cell::UnsafeCell;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::{ptr, slice};

#[cfg(feature = "loom")]
use loom::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
#[cfg(not(feature = "loom"))]
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[repr(align(64))]
struct CacheLine<T>(T);

struct Geometry<const N: usize, const SEGMENTS: usize, const BLOCK: usize>;

impl<const N: usize, const S: usize, const B: usize> Geometry<N, S, B> {
    const SEGMENTS: usize = if S == 0 { if N < 4 { N } else { 4 } } else { S };
    const SEGMENT_SIZE: usize = N / Self::SEGMENTS;
    const BLOCK: usize = if B != 0 {
        B
    } else if Self::SEGMENT_SIZE < 64 {
        Self::SEGMENT_SIZE
    } else {
        64
    };
    const VALID: () = {
        assert!(
            N >= 2 && N.is_power_of_two() && N <= usize::MAX / 2,
            "invalid capacity"
        );
        assert!(
            Self::SEGMENTS >= 2 && Self::SEGMENTS.is_power_of_two() && Self::SEGMENTS <= N,
            "invalid segment count"
        );
        assert!(
            Self::BLOCK.is_power_of_two() && Self::BLOCK <= Self::SEGMENT_SIZE,
            "invalid publication block"
        );
    };
}

#[inline]
fn available(end: usize, pos: usize, capacity: usize) -> bool {
    // Forward distances 1..=capacity map to 0..capacity; an empty or stale
    // observation lies outside that unsigned interval.
    end.wrapping_sub(pos).wrapping_sub(1) < capacity
}

// These types are implementation details of the two public queue aliases.
mod publication {
    use super::*;

    pub trait Publication: Sized {
        fn empty(cursor: usize) -> Self;
        fn publish(&self, start: usize, count: usize, block: usize, capacity: usize);
        fn acquire(&self, pos: usize, block: usize, capacity: usize) -> usize;
    }

    pub struct Banked([CacheLine<AtomicUsize>; 8]);

    impl Publication for Banked {
        fn empty(cursor: usize) -> Self {
            Self(std::array::from_fn(|_| CacheLine(AtomicUsize::new(cursor))))
        }

        #[inline]
        fn publish(&self, start: usize, count: usize, block: usize, capacity: usize) {
            let end = start.wrapping_add(count);
            let banks = (capacity / block).min(self.0.len());
            // Each touched bank certifies the entire initialized batch. This
            // also refreshes banks skipped over by a reader consuming a prefix.
            let blocks = ((start & (block - 1)) + count).div_ceil(block);
            for i in 0..blocks.min(banks) {
                self.0[(start / block).wrapping_add(i) & (banks - 1)]
                    .0
                    .store(end, Ordering::Release);
            }
        }

        #[inline]
        fn acquire(&self, pos: usize, block: usize, capacity: usize) -> usize {
            let banks = (capacity / block).min(self.0.len());
            self.0[(pos / block) & (banks - 1)]
                .0
                .load(Ordering::Acquire)
        }
    }

    pub struct TwoTier {
        exact: CacheLine<AtomicUsize>,
        completed: CacheLine<AtomicUsize>,
    }

    impl Publication for TwoTier {
        fn empty(cursor: usize) -> Self {
            Self {
                exact: CacheLine(AtomicUsize::new(cursor)),
                completed: CacheLine(AtomicUsize::new(cursor)),
            }
        }

        #[inline]
        fn publish(&self, start: usize, count: usize, block: usize, _: usize) {
            let end = start.wrapping_add(count);
            self.exact.0.store(end, Ordering::Release);
            if block > 1 && (end & (block - 1)) < count {
                self.completed
                    .0
                    .store(end & !(block - 1), Ordering::Release);
            }
        }

        #[inline]
        fn acquire(&self, pos: usize, block: usize, capacity: usize) -> usize {
            if block > 1 {
                let boundary = self.completed.0.load(Ordering::Acquire);
                if available(boundary, pos, capacity) {
                    return boundary;
                }
            }
            self.exact.0.load(Ordering::Acquire)
        }
    }
}

use publication::Publication;

#[repr(C)]
struct Shared<T, const N: usize, P> {
    publication: P,
    released: CacheLine<AtomicUsize>,
    slots: CacheLine<[UnsafeCell<MaybeUninit<T>>; N]>,
    // Per-slot Loom witnesses track each access, including the full lifetime
    // of a batch borrow. The actual payload keeps its contiguous layout.
    #[cfg(feature = "loom")]
    accesses: Box<[loom::cell::UnsafeCell<()>]>,
}

// SAFETY: The unique writer alone initializes unpublished slots. A release
// publication followed by a reader acquire transfers a contiguous prefix. A
// reader holds exclusive permission to expose that prefix until it releases
// the segment. Only after acquiring that release can the writer reuse it.
unsafe impl<T: Send, const N: usize, P: Sync> Sync for Shared<T, N, P> {}

impl<T, const N: usize, P: Publication> Shared<T, N, P> {
    fn new(cursor: usize) -> Arc<Self> {
        #[cfg(not(feature = "loom"))]
        {
            // Construct the header in its allocation. All bit patterns,
            // including uninitialized storage, are valid for the slot array.
            let mut shared = Arc::<Self>::new_uninit();
            let raw = Arc::get_mut(&mut shared).unwrap().as_mut_ptr();
            // SAFETY: raw points to an exclusively owned, properly aligned
            // allocation. These are the only fields requiring initialization.
            unsafe {
                ptr::addr_of_mut!((*raw).publication).write(P::empty(cursor));
                ptr::addr_of_mut!((*raw).released).write(CacheLine(AtomicUsize::new(cursor)));
                shared.assume_init()
            }
        }
        #[cfg(feature = "loom")]
        {
            Arc::new(Self {
                publication: P::empty(cursor),
                released: CacheLine(AtomicUsize::new(cursor)),
                slots: CacheLine(std::array::from_fn(|_| {
                    UnsafeCell::new(MaybeUninit::uninit())
                })),
                accesses: (0..N).map(|_| loom::cell::UnsafeCell::new(())).collect(),
            })
        }
    }

    // These accessors are private. The endpoints below supply only ranges
    // wholly inside their current writable or published prefix.
    #[inline]
    unsafe fn write_range<R>(
        &self,
        index: usize,
        count: usize,
        write: impl FnOnce(*mut T) -> R,
    ) -> R {
        debug_assert!(count <= N - index);
        #[cfg(feature = "loom")]
        let _access: Vec<_> = self.accesses[index..index + count]
            .iter()
            .map(|c| c.get_mut())
            .collect();
        // SAFETY: the caller has exclusive access to this range. Derive the
        // pointer from the entire array; both wrappers have T's stride.
        let cells = self.slots.0.as_ptr();
        write(unsafe { UnsafeCell::raw_get(cells.add(index)).cast::<T>() })
    }

    #[inline]
    unsafe fn read_range<R>(&self, index: usize, count: usize, read: impl FnOnce(&[T]) -> R) -> R {
        debug_assert!(count <= N - index);
        #[cfg(feature = "loom")]
        let _access: Vec<_> = self.accesses[index..index + count]
            .iter()
            .map(|c| c.get())
            .collect();
        // SAFETY: acquired publication certifies these initialized slots and
        // the reader cannot release or advance them during the callback.
        let cells = self.slots.0.as_ptr();
        let start = unsafe { UnsafeCell::raw_get(cells.add(index)).cast::<T>() };
        read(unsafe { slice::from_raw_parts(start, count) })
    }
}

/// Bounded banked publication. At most eight distinct cache lines carry
/// published ends. Choose the [queue parameters](self#configuration), then
/// call [`create()`](Queue::create) to obtain the [`Writer`] and [`Reader`].
pub type BankedSpscQueue<T, const N: usize, const SEGMENTS: usize = 0, const BLOCK: usize = 0> =
    Queue<T, N, SEGMENTS, BLOCK, publication::Banked>;

/// The default single-producer, single-consumer queue uses two-tier publication.
/// Choose the [queue parameters](self#configuration), then call
/// [`create()`](Queue::create) to obtain the [`Writer`] and [`Reader`].
pub type SpscQueue<T, const N: usize, const SEGMENTS: usize = 0, const BLOCK: usize = 0> =
    TwoTierSpscQueue<T, N, SEGMENTS, BLOCK>;

/// Exact publication after every commit and a separate completed-block cursor.
/// Choose the [queue parameters](self#configuration), then call
/// [`create()`](Queue::create) to obtain the [`Writer`] and [`Reader`].
pub type TwoTierSpscQueue<T, const N: usize, const SEGMENTS: usize = 0, const BLOCK: usize = 0> =
    Queue<T, N, SEGMENTS, BLOCK, publication::TwoTier>;

/// Writer for the banked publication policy.
pub type BankedWriter<T, const N: usize, const SEGMENTS: usize = 0, const BLOCK: usize = 0> =
    Writer<T, N, SEGMENTS, BLOCK, publication::Banked>;
/// Reader for the banked publication policy.
pub type BankedReader<T, const N: usize, const SEGMENTS: usize = 0, const BLOCK: usize = 0> =
    Reader<T, N, SEGMENTS, BLOCK, publication::Banked>;

/// Writer for the two-tier publication policy.
pub type TwoTierWriter<T, const N: usize, const SEGMENTS: usize = 0, const BLOCK: usize = 0> =
    Writer<T, N, SEGMENTS, BLOCK, publication::TwoTier>;
/// Reader for the two-tier publication policy.
pub type TwoTierReader<T, const N: usize, const SEGMENTS: usize = 0, const BLOCK: usize = 0> =
    Reader<T, N, SEGMENTS, BLOCK, publication::TwoTier>;

/// Factory for a linked writer and reader. Use one of the named publication policies.
pub struct Queue<T, const N: usize, const SEGMENTS: usize, const BLOCK: usize, P>(
    PhantomData<(T, P)>,
);

impl<T, const N: usize, const S: usize, const B: usize, P: Publication> EndpointTypes
    for Queue<T, N, S, B, P>
{
    type Writer = Writer<T, N, S, B, P>;
    type Reader = Reader<T, N, S, B, P>;
}

impl<T: Copy, const N: usize, const S: usize, const B: usize, P: Publication> Queue<T, N, S, B, P> {
    /// Creates exactly one writer and one reader. Each may be moved to its own thread when T is Send.
    pub fn create() -> (WriterOf<Self>, ReaderOf<Self>) {
        Self::create_at(0)
    }

    fn create_at(cursor: usize) -> (WriterOf<Self>, ReaderOf<Self>) {
        let () = Geometry::<N, S, B>::VALID;
        let size = Geometry::<N, S, B>::SEGMENT_SIZE;
        let state = Shared::new(cursor);
        let writer = Writer {
            state: state.clone(),
            pos: cursor,
            limit: cursor.wrapping_add(N),
        };
        let reader = Reader {
            state,
            pos: cursor,
            published: cursor,
            limit: cursor,
            segment_end: (cursor & !(size - 1)).wrapping_add(size),
        };
        (writer, reader)
    }
}

/// Sole producer. All writer positions and reusable limits are thread-local.
#[repr(align(64))]
pub struct Writer<T, const N: usize, const SEGMENTS: usize, const BLOCK: usize, P> {
    state: Arc<Shared<T, N, P>>,
    pos: usize,
    limit: usize,
}

impl<T: Copy, const N: usize, const S: usize, const B: usize, P: Publication>
    Writer<T, N, S, B, P>
{
    #[inline]
    fn prepare(&mut self) -> bool {
        if self.pos == self.limit {
            self.limit = self
                .state
                .released
                .0
                .load(Ordering::Acquire)
                .wrapping_add(N);
        }
        self.pos != self.limit
    }

    #[inline]
    fn batch_size(&mut self, requested: usize) -> usize {
        if requested == 0 || !self.prepare() {
            return 0;
        }
        requested
            .min(self.limit.wrapping_sub(self.pos))
            .min(N - (self.pos & (N - 1)))
    }

    #[inline]
    fn commit(&mut self, count: usize) {
        let start = self.pos;
        self.pos = start.wrapping_add(count);
        self.state
            .publication
            .publish(start, count, Geometry::<N, S, B>::BLOCK, N);
    }

    /// Publishes one value, or returns it if no slot is reusable.
    #[inline]
    pub fn try_push(&mut self, value: T) -> Result<(), T> {
        if !self.prepare() {
            return Err(value);
        }
        // SAFETY: prepare granted this writer the next slot.
        unsafe {
            self.state
                .write_range(self.pos & (N - 1), 1, |dst| dst.write(value));
        }
        self.commit(1);
        Ok(())
    }

    /// Calls the constructor only when space is available. A panic publishes nothing.
    #[must_use = "false means the item was not published"]
    #[inline]
    pub fn try_push_with(&mut self, construct: impl FnOnce() -> T) -> bool {
        if !self.prepare() {
            return false;
        }
        // SAFETY: the new value is written before publication, in an exclusively owned slot.
        unsafe {
            self.state
                .write_range(self.pos & (N - 1), 1, |dst| dst.write(construct()));
        }
        self.commit(1);
        true
    }

    /// Construct one item directly in its final slot. A full queue skips the
    /// initializer. A panic during construction leaves the slot unpublished.
    #[must_use = "false means the item was not published"]
    #[inline]
    pub fn try_emplace(&mut self, init: InPlaceInit<T, impl FnOnce(*mut T)>) -> bool {
        if !self.prepare() {
            return false;
        }
        // SAFETY: prepare granted this writer exclusive access. The initializer
        // guarantees that normal return leaves a valid T in the destination.
        unsafe {
            self.state
                .write_range(self.pos & (N - 1), 1, |dst| init.write_to(dst));
        }
        self.commit(1);
        true
    }

    /// Copies the largest contiguous prefix that fits before the physical ring end.
    /// A short write leaves the suffix with the caller. Zero means no progress.
    ///
    /// ```
    /// # #[cfg(not(feature = "loom"))] {
    /// use bring::queues::spsc::SpscQueue;
    ///
    /// let (mut writer, mut reader) = SpscQueue::<u32, 4>::create();
    /// let mut pending = &[10, 11, 12, 13, 14, 15][..];
    /// while !pending.is_empty() {
    ///     let written = writer.push_slice(pending);
    ///     if written == 0 {
    ///         break; // Keep the suffix until the reader frees space.
    ///     }
    ///     pending = &pending[written..];
    /// }
    /// assert_eq!(pending, &[14, 15]);
    /// assert_eq!(reader.consume_batch(4, |items| assert_eq!(items, &[10, 11, 12, 13])), 4);
    /// assert_eq!(writer.push_slice(pending), pending.len());
    /// # }
    /// ```
    #[must_use = "only the returned prefix was published; retain the remaining input"]
    #[inline]
    pub fn push_slice(&mut self, values: &[T]) -> usize {
        let count = self.batch_size(values.len());
        if count > 0 {
            // SAFETY: both ranges hold count elements. The unread ring may be
            // borrowed as source; the writer only touches reusable slots.
            unsafe {
                self.state.write_range(self.pos & (N - 1), count, |dst| {
                    ptr::copy_nonoverlapping(values.as_ptr(), dst, count)
                });
            }
            self.commit(count);
        }
        count
    }

    /// Constructs up to `requested` contiguous items and returns the number published.
    /// Each call to `make` receives an index starting at zero for this batch.
    /// A panic leaves the entire batch unpublished.
    #[must_use = "the returned count is the number of items published"]
    #[inline]
    pub fn produce_batch(&mut self, requested: usize, mut make: impl FnMut(usize) -> T) -> usize {
        let count = self.batch_size(requested);
        if count > 0 {
            // SAFETY: all count slots are writable and the private ring position
            // advances only after every constructor returns. T has no destructor.
            unsafe {
                self.state.write_range(self.pos & (N - 1), count, |dst| {
                    for index in 0..count {
                        dst.add(index).write(make(index));
                    }
                });
            }
            self.commit(count);
        }
        count
    }

    /// Lend up to `requested` writable slots, stopping at the physical ring end.
    /// Publish and return the number initialized through the batch on normal return.
    /// If no slots are available the callback is skipped. A panic publishes nothing.
    #[must_use = "the returned count is the number of items published"]
    #[inline]
    pub fn produce_up_to(
        &mut self,
        requested: usize,
        fill: impl FnOnce(&mut WriteBatch<'_, T>),
    ) -> usize {
        let count = self.batch_size(requested);
        if count == 0 {
            return 0;
        }
        // SAFETY: batch_size bounds the offer by reusable space and the physical end.
        let initialized = unsafe {
            self.state.write_range(self.pos & (N - 1), count, |dst| {
                WriteBatch::fill(dst, count, fill)
            })
        };
        if initialized != 0 {
            self.commit(initialized);
        }
        initialized
    }
}

/// Sole consumer. Completed segments are reclaimed only after borrowed payload leaves the callback.
#[repr(align(64))]
pub struct Reader<T, const N: usize, const SEGMENTS: usize, const BLOCK: usize, P> {
    state: Arc<Shared<T, N, P>>,
    pos: usize,
    published: usize,
    limit: usize,
    segment_end: usize,
}

impl<T: Copy, const N: usize, const S: usize, const B: usize, P: Publication>
    Reader<T, N, S, B, P>
{
    /// Releases a fully consumed segment when the caller parks on a boundary.
    #[inline]
    pub fn release(&mut self) {
        if self.pos == self.segment_end {
            self.state.released.0.store(self.pos, Ordering::Release);
            self.segment_end = self
                .segment_end
                .wrapping_add(Geometry::<N, S, B>::SEGMENT_SIZE);
        }
    }

    #[inline]
    fn prepare(&mut self) -> bool {
        if self.pos != self.limit {
            return true;
        }
        self.release();
        if self.pos == self.published {
            let end = self
                .state
                .publication
                .acquire(self.pos, Geometry::<N, S, B>::BLOCK, N);
            if !available(end, self.pos, N) {
                return false;
            }
            self.published = end;
        }
        self.update_limit();
        true
    }

    #[inline]
    fn update_limit(&mut self) {
        self.limit = self.pos.wrapping_add(
            self.published
                .wrapping_sub(self.pos)
                .min(self.segment_end.wrapping_sub(self.pos)),
        );
    }

    /// Copies the next value from the published prefix.
    #[inline]
    pub fn try_pop(&mut self) -> Option<T> {
        self.try_consume(|value| *value)
    }

    /// Borrows the next item and returns `Some(consume(item))`. For example,
    /// `reader.try_consume(|quote| quote.price)` extracts a price without copying
    /// the rest of the quote. When the callback returns, the borrow ends and the
    /// reader advances. Use [`try_pop`](Self::try_pop) for an owned copy of the item.
    /// If no item is visible, returns `None` without invoking the callback.
    /// If the callback panics, the item stays at the front.
    #[inline]
    pub fn try_consume<R>(&mut self, consume: impl FnOnce(&T) -> R) -> Option<R> {
        if !self.prepare() {
            return None;
        }
        // SAFETY: prepare acquired publication through this slot.
        let result = unsafe {
            self.state
                .read_range(self.pos & (N - 1), 1, |items| consume(&items[0]))
        };
        self.pos = self.pos.wrapping_add(1);
        Some(result)
    }

    /// Borrows an acquired contiguous prefix, which may cross reclamation segments.
    /// Completed segments are returned to the writer when the callback returns.
    #[inline]
    pub fn consume_batch(&mut self, requested: usize, consume: impl FnOnce(&[T])) -> usize {
        if requested == 0 || !self.prepare() {
            return 0;
        }
        let start = self.pos;
        let count = requested
            .min(self.published.wrapping_sub(start))
            .min(N - (start & (N - 1)));
        // SAFETY: this whole range was published, fits in the allocation and
        // remains unavailable for reuse until after the callback.
        unsafe {
            self.state.read_range(start & (N - 1), count, consume);
        }
        self.pos = start.wrapping_add(count);
        if count >= self.segment_end.wrapping_sub(start) {
            let size = Geometry::<N, S, B>::SEGMENT_SIZE;
            let completed = self.pos & !(size - 1);
            self.state.released.0.store(completed, Ordering::Release);
            self.segment_end = completed.wrapping_add(size);
        }
        self.update_limit();
        count
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;

    #[test]
    fn both_policies_cross_counter_rollover_in_batches() {
        fn check<P: Publication>() {
            let (mut w, mut r) = Queue::<usize, 16, 4, 2, P>::create_at(usize::MAX - 7);
            for first in (0..128).step_by(8) {
                assert_eq!(w.produce_batch(8, |i| first + i), 8);
                assert_eq!(
                    r.consume_batch(8, |v| assert!(v.iter().copied().eq(first..first + 8))),
                    8
                );
            }
        }
        check::<publication::Banked>();
        check::<publication::TwoTier>();
    }
}
