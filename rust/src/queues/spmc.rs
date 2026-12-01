//! Lossless, single-writer broadcast of fixed-size values to independent readers.
//! A subscriber starts at a live tail. Slow or idle readers can stop segment reuse.
//! A reader can consume a previously acquired prefix without polling after every item.
//! Each write publishes the exact tail. Blocks larger than one also publish their
//! completed boundaries to a separate cursor.

use super::WriteBatch;
use super::init::InPlaceInit;
use crate::EndpointTypes;

#[cfg(feature = "loom")]
use loom::sync::{Arc, atomic::AtomicUsize};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};
#[cfg(not(feature = "loom"))]
use std::sync::{Arc, atomic::AtomicUsize};
use std::{cell::UnsafeCell, marker::PhantomData, mem::MaybeUninit, ptr, slice};

const CLOSED: usize = 1 << (usize::BITS - 1);

#[repr(align(64))]
struct CacheLine<T>(T);

struct Segment {
    pins: AtomicUsize,
    // Updated only while closed and empty. Read only after acquiring a pin.
    begin: AtomicUsize,
}

struct State<T, const N: usize> {
    tail: CacheLine<AtomicUsize>,
    block_end: CacheLine<AtomicUsize>,
    registrations: CacheLine<AtomicUsize>,
    segments: Box<[CacheLine<Segment>]>,
    payload: Box<CacheLine<UnsafeCell<[MaybeUninit<T>; N]>>>,
    #[cfg(feature = "loom")]
    access: Box<[loom::cell::UnsafeCell<()>]>,
}

// SAFETY: A single writer owns every unpublished slot. Publication release/acquire
// exposes only initialized slots. Readers pin their segment through the callback,
// then release the pin before the writer can acquire that incarnation for reuse.
// T is shareable between readers and can be transferred from the writer's thread.
unsafe impl<T: Send + Sync, const N: usize> Sync for State<T, N> {}

impl<T, const N: usize> State<T, N> {
    fn segment(&self, i: usize) -> &Segment {
        &self.segments[i].0
    }

    fn transfer_pin(&self, from: usize, to: usize) {
        // An acquired publication and the predecessor pin protect the destination.
        // Increment before releasing the old pin so the writer cannot lap us.
        self.segment(to).pins.fetch_add(1, Relaxed);
        self.segment(from).pins.fetch_sub(1, Release);
    }

    // The caller controls the initialized range, its pin and synchronization.
    fn slot(&self, pos: usize) -> *mut T {
        self.payload.0.get().cast::<T>().wrapping_add(pos & (N - 1))
    }

    #[cfg(feature = "loom")]
    fn read_access(&self, pos: usize, count: usize) -> Vec<loom::cell::ConstPtr<()>> {
        let index = pos & (N - 1);
        self.access[index..index + count]
            .iter()
            .map(|c| c.get())
            .collect()
    }

    #[cfg(feature = "loom")]
    fn write_access(&self, pos: usize, count: usize) -> Vec<loom::cell::MutPtr<()>> {
        let index = pos & (N - 1);
        self.access[index..index + count]
            .iter()
            .map(|c| c.get_mut())
            .collect()
    }
}

/// A single producer broadcasts each item to every current subscriber.
///
/// - `T` is a `Copy + Send + Sync` payload. Subscribers can borrow the same item.
/// - `N` counts slots. It must be a power of two from 2 through `usize::MAX / 2`.
/// - `S` is the number of reclamation segments. Choose a power of two from
///   2 through `N`, or zero (the default) for `min(4, N)`.
/// - `B` is the publication block size in items. Choose a power of two that
///   fits in one segment. Zero (the default) selects the smaller of eight
///   and the segment size.
pub struct SpmcBroadcastQueue<T, const N: usize, const S: usize = 0, const B: usize = 0>(
    PhantomData<T>,
);

impl<T, const N: usize, const S: usize, const B: usize> EndpointTypes
    for SpmcBroadcastQueue<T, N, S, B>
{
    type Writer = Writer<T, N, S, B>;
    type Reader = Reader<T, N, S, B>;
}

/// Producer endpoint. Move it to another thread to transfer exclusive ownership.
#[repr(align(64))]
pub struct Writer<T, const N: usize, const S: usize = 0, const B: usize = 0> {
    state: Arc<State<T, N>>,
    pos: usize,
    segment_end: usize,
}

/// Cloneable handle for joining a running broadcast. It holds no reader pin.
pub struct Subscriptions<T, const N: usize, const S: usize = 0, const B: usize = 0> {
    state: Arc<State<T, N>>,
}

/// Subscriber endpoint. Dropping it immediately releases its pin.
#[repr(align(64))]
pub struct Reader<T, const N: usize, const S: usize = 0, const B: usize = 0> {
    state: Arc<State<T, N>>,
    pos: usize,
    published: usize,
    limit: usize,
    segment_end: usize,
}

impl<T, const N: usize, const S: usize, const B: usize> SpmcBroadcastQueue<T, N, S, B> {
    const SEGMENTS: usize = if S != 0 {
        S
    } else if N < 4 {
        N
    } else {
        4
    };
    const SEGMENT_SIZE: usize = N / Self::SEGMENTS;
    const BLOCK: usize = if B != 0 {
        B
    } else if Self::SEGMENT_SIZE < 8 {
        Self::SEGMENT_SIZE
    } else {
        8
    };
    const VALID: () = {
        assert!(N >= 2 && N.is_power_of_two() && N <= usize::MAX / 2);
        assert!(Self::SEGMENTS >= 2 && Self::SEGMENTS <= N && Self::SEGMENTS.is_power_of_two());
        assert!(Self::BLOCK.is_power_of_two() && Self::BLOCK <= Self::SEGMENT_SIZE);
    };

    fn segment_index(pos: usize) -> usize {
        (pos / Self::SEGMENT_SIZE) & (Self::SEGMENTS - 1)
    }
}

impl<T: Copy + Send + Sync, const N: usize, const S: usize, const B: usize>
    SpmcBroadcastQueue<T, N, S, B>
{
    /// Creates an empty queue with one writer and a handle for registering readers.
    /// [Subscribe](Subscriptions::try_subscribe) before publishing the first item
    /// a reader should receive.
    pub fn create() -> (Writer<T, N, S, B>, Subscriptions<T, N, S, B>) {
        Self::create_at(0)
    }

    fn create_at(start: usize) -> (Writer<T, N, S, B>, Subscriptions<T, N, S, B>) {
        let () = Self::VALID;
        debug_assert_eq!(start & (N - 1), 0);
        let segments = (0..Self::SEGMENTS)
            .map(|i| {
                CacheLine(Segment {
                    pins: AtomicUsize::new(if i == 0 { 0 } else { CLOSED }),
                    begin: AtomicUsize::new(start),
                })
            })
            .collect();
        // SAFETY: the allocation contains only an aligned UnsafeCell of
        // MaybeUninit<T> elements. Every bit pattern, including uninitialized
        // bytes, is valid for that storage. No T is read before publication.
        let payload = unsafe { Box::new_uninit().assume_init() };
        let state = Arc::new(State {
            tail: CacheLine(AtomicUsize::new(start)),
            block_end: CacheLine(AtomicUsize::new(start)),
            registrations: CacheLine(AtomicUsize::new(0)),
            segments,
            payload,
            #[cfg(feature = "loom")]
            access: (0..N).map(|_| loom::cell::UnsafeCell::new(())).collect(),
        });
        let writer = Writer {
            state: state.clone(),
            pos: start,
            segment_end: start.wrapping_add(Self::SEGMENT_SIZE),
        };
        (writer, Subscriptions { state })
    }
}

impl<T: Copy + Send + Sync, const N: usize, const S: usize, const B: usize> Writer<T, N, S, B> {
    fn prepare_write(&mut self) -> bool {
        if self.pos != self.segment_end {
            return true;
        }
        let next = SpmcBroadcastQueue::<T, N, S, B>::segment_index(self.pos);
        let dest = self.state.segment(next);
        if dest.pins.load(Acquire) != CLOSED {
            return false;
        }
        let prev = next.wrapping_sub(1) & (SpmcBroadcastQueue::<T, N, S, B>::SEGMENTS - 1);
        self.state.segment(prev).pins.fetch_or(CLOSED, AcqRel);
        dest.begin.store(self.pos, Relaxed);
        dest.pins.store(0, Release);
        self.segment_end = self
            .segment_end
            .wrapping_add(SpmcBroadcastQueue::<T, N, S, B>::SEGMENT_SIZE);
        true
    }

    fn publish(&mut self, count: usize) {
        self.pos = self.pos.wrapping_add(count);
        self.state.tail.0.store(self.pos, Release);
        let mask = SpmcBroadcastQueue::<T, N, S, B>::BLOCK - 1;
        if mask != 0 && (self.pos & mask) < count {
            self.state.block_end.0.store(self.pos & !mask, Release);
        }
    }

    /// Publish one item. A blocked writer gets the offered value back.
    pub fn try_push(&mut self, value: T) -> Result<(), T> {
        if self.try_push_with(|| value) {
            Ok(())
        } else {
            Err(value)
        }
    }

    /// Calls the constructor only when space is available. A panic publishes nothing.
    /// Use [`try_emplace`](Self::try_emplace) to initialize the final slot directly.
    #[must_use = "false means the item was not published"]
    #[inline]
    pub fn try_push_with(&mut self, construct: impl FnOnce() -> T) -> bool {
        if !self.prepare_write() {
            return false;
        }
        {
            #[cfg(feature = "loom")]
            let _access = self.state.write_access(self.pos, 1);
            // SAFETY: this writer alone may access the next unpublished slot.
            unsafe {
                self.state.slot(self.pos).write(construct());
            }
        }
        self.publish(1);
        true
    }

    /// Construct one item directly in its final slot. A blocked writer skips
    /// the initializer. A panic during construction leaves the slot unpublished.
    #[must_use = "false means the item was not published"]
    #[inline]
    pub fn try_emplace(&mut self, init: InPlaceInit<T, impl FnOnce(*mut T)>) -> bool {
        if !self.prepare_write() {
            return false;
        }
        {
            #[cfg(feature = "loom")]
            let _access = self.state.write_access(self.pos, 1);
            // SAFETY: the slot is exclusively writable until the release below.
            // The initializer completes the T before returning normally.
            unsafe { init.write_to(self.state.slot(self.pos)) };
        }
        self.publish(1);
        true
    }

    fn batch_size(&mut self, requested: usize) -> usize {
        if requested == 0 || !self.prepare_write() {
            return 0;
        }
        requested.min(self.segment_end.wrapping_sub(self.pos))
    }

    /// Publish a contiguous prefix of the input, stopping at the segment boundary.
    /// Advance the input by the returned count. If the count is zero, keep the
    /// remaining input until the readers free a segment.
    #[must_use = "only the returned prefix was published; retain the remaining input"]
    pub fn write_batch(&mut self, values: &[T]) -> usize {
        let count = self.batch_size(values.len());
        if count == 0 {
            return 0;
        }
        {
            #[cfg(feature = "loom")]
            let _access = self.state.write_access(self.pos, count);
            // SAFETY: the writable prefix is contiguous and disjoint from any
            // borrowed (published) source. The source contains at least count items.
            unsafe {
                ptr::copy_nonoverlapping(values.as_ptr(), self.state.slot(self.pos), count);
            }
        }
        self.publish(count);
        count
    }

    /// Lend up to `requested` writable slots, stopping at the segment boundary.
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
        let initialized = {
            #[cfg(feature = "loom")]
            let _access = self.state.write_access(self.pos, count);
            // SAFETY: the writer owns this unpublished prefix of the open segment.
            unsafe { WriteBatch::fill(self.state.slot(self.pos), count, fill) }
        };
        if initialized != 0 {
            self.publish(initialized);
        }
        initialized
    }
}

impl<T, const N: usize, const S: usize, const B: usize> Clone for Subscriptions<T, N, S, B> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
        }
    }
}

impl<T: Copy + Send + Sync, const N: usize, const S: usize, const B: usize>
    Subscriptions<T, N, S, B>
{
    /// Join at a committed tail observed during registration. A race with other
    /// registrations or a segment transition can require a caller-controlled retry.
    pub fn try_subscribe(&self) -> Option<Reader<T, N, S, B>> {
        let state = &self.state;
        let registered = state.registrations.0.load(Relaxed);
        if registered == CLOSED - 1
            || state
                .registrations
                .0
                .compare_exchange(registered, registered + 1, Relaxed, Relaxed)
                .is_err()
        {
            return None;
        }
        for (index, segment) in state.segments.iter().enumerate() {
            let pins = &segment.0.pins;
            let count = pins.load(Relaxed);
            if count & CLOSED != 0
                || pins
                    .compare_exchange(count, count + 1, Acquire, Relaxed)
                    .is_err()
            {
                continue;
            }
            // The CAS can succeed in a later incarnation after a lap. Sample
            // both begin and tail after acquiring the pin.
            let begin = segment.0.begin.load(Relaxed);
            let pos = state.tail.0.load(Acquire);
            debug_assert!(pos.wrapping_sub(begin) <= N);
            let size = SpmcBroadcastQueue::<T, N, S, B>::SEGMENT_SIZE;
            let segment_end = if pos == begin {
                // The producer opened this segment; its first write may still be in flight.
                begin.wrapping_add(size)
            } else {
                // Pin the segment of the last *published* item, even at an exact boundary.
                let last = pos.wrapping_sub(1);
                let target = SpmcBroadcastQueue::<T, N, S, B>::segment_index(last);
                if target != index {
                    state.transfer_pin(index, target);
                }
                (last | (size - 1)).wrapping_add(1)
            };
            return Some(Reader {
                state: state.clone(),
                pos,
                published: pos,
                limit: pos,
                segment_end,
            });
        }
        state.registrations.0.fetch_sub(1, Relaxed);
        None
    }
}

impl<T: Copy + Send + Sync, const N: usize, const S: usize, const B: usize> Reader<T, N, S, B> {
    fn published_end(&self) -> Option<usize> {
        let pos = self.pos;
        if SpmcBroadcastQueue::<T, N, S, B>::BLOCK > 1 {
            let block = self.state.block_end.0.load(Acquire);
            if (1..=N).contains(&block.wrapping_sub(pos)) {
                return Some(block);
            }
        }
        let tail = self.state.tail.0.load(Acquire);
        (1..=N).contains(&tail.wrapping_sub(pos)).then_some(tail)
    }

    fn prepare_read(&mut self) -> bool {
        if self.pos != self.limit {
            return true;
        }
        if self.pos == self.published {
            let Some(end) = self.published_end() else {
                return false;
            };
            self.published = end;
        }
        let size = SpmcBroadcastQueue::<T, N, S, B>::SEGMENT_SIZE;
        if self.pos == self.segment_end {
            self.state.transfer_pin(
                SpmcBroadcastQueue::<T, N, S, B>::segment_index(self.pos.wrapping_sub(1)),
                SpmcBroadcastQueue::<T, N, S, B>::segment_index(self.pos),
            );
            self.segment_end = self.segment_end.wrapping_add(size);
        }
        let count = self
            .published
            .wrapping_sub(self.pos)
            .min(self.segment_end.wrapping_sub(self.pos));
        self.limit = self.pos.wrapping_add(count);
        true
    }

    /// Borrows the next item and returns `Some(consume(item))`. On normal
    /// return, only this subscriber advances. If no item is visible, returns
    /// `None` without invoking the callback. If the callback panics, this
    /// reader stays at the item and keeps its segment pinned.
    ///
    /// Use [`try_pop`](Self::try_pop) for an owned copy of the whole item.
    ///
    /// ```
    /// # #[cfg(not(feature = "loom"))] {
    /// use bring::queues::spmc::SpmcBroadcastQueue;
    /// let (mut writer, subscriptions) = SpmcBroadcastQueue::<[u8; 128], 4>::create();
    /// let mut reader = subscriptions.try_subscribe().unwrap();
    /// writer.try_push([0; 128]).unwrap();
    /// assert_eq!(reader.try_consume(|packet| packet[0] != 0), Some(false));
    /// assert_eq!(reader.try_consume(|packet| packet[0] != 0), None);
    /// # }
    /// ```
    pub fn try_consume<R>(&mut self, consume: impl FnOnce(&T) -> R) -> Option<R> {
        if !self.prepare_read() {
            return None;
        }
        let result = {
            #[cfg(feature = "loom")]
            let _access = self.state.read_access(self.pos, 1);
            // SAFETY: publication was acquired and this endpoint holds the
            // segment pin through the callback. All overlapping readers use &T.
            consume(unsafe { &*self.state.slot(self.pos) })
        };
        self.pos = self.pos.wrapping_add(1);
        Some(result)
    }

    /// Copies the next published item and advances only this subscriber.
    /// Returns `None` when no new item is visible.
    pub fn try_pop(&mut self) -> Option<T> {
        self.try_consume(|item| *item)
    }

    /// Borrow at most one contiguous segment prefix through the callback.
    pub fn consume_batch(&mut self, requested: usize, consume: impl FnOnce(&[T])) -> usize {
        if requested == 0 || !self.prepare_read() {
            return 0;
        }
        let count = requested.min(self.limit.wrapping_sub(self.pos));
        {
            #[cfg(feature = "loom")]
            let _access = self.state.read_access(self.pos, count);
            // SAFETY: the pin protects every initialized element in this prefix.
            // The segment limit prevents wrapping past the allocation.
            consume(unsafe { slice::from_raw_parts(self.state.slot(self.pos), count) });
        }
        self.pos = self.pos.wrapping_add(count);
        count
    }
}

impl<T, const N: usize, const S: usize, const B: usize> Drop for Reader<T, N, S, B> {
    fn drop(&mut self) {
        let index =
            SpmcBroadcastQueue::<T, N, S, B>::segment_index(self.segment_end.wrapping_sub(1));
        self.state.segment(index).pins.fetch_sub(1, Release);
        self.state.registrations.0.fetch_sub(1, Relaxed);
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;

    #[test]
    fn published_and_pinned_positions_cross_usize_wrap() {
        let (mut writer, joins) = SpmcBroadcastQueue::<usize, 8, 2, 2>::create_at(usize::MAX - 7);
        let mut steady = joins.try_subscribe().unwrap();
        for pos in 0..32 {
            let mut late = joins.try_subscribe().unwrap();
            assert_eq!(late.try_pop(), None);
            writer.try_push(pos).unwrap();
            assert_eq!(steady.try_pop(), Some(pos));
            assert_eq!(late.try_pop(), Some(pos));
        }
    }

    #[test]
    fn joining_after_open_but_before_first_publication() {
        let (mut writer, joins) = SpmcBroadcastQueue::<usize, 4, 2>::create();
        assert_eq!(writer.write_batch(&[0, 1]), 2);
        assert!(writer.prepare_write());
        let mut late = joins.try_subscribe().unwrap();
        assert_eq!(late.try_pop(), None);
        writer.try_push(2).unwrap();
        writer.try_push(3).unwrap();
        writer.try_push(4).unwrap();
        assert_eq!(late.try_pop(), Some(2));
        assert_eq!(late.try_pop(), Some(3));
        assert_eq!(late.try_pop(), Some(4));
    }
}
