use core::marker::PhantomData;
use core::mem::MaybeUninit;
use core::ops::Deref;

#[cfg(feature = "loom")]
mod sync {
    pub(crate) use loom::cell::{ConstPtr, MutPtr, UnsafeCell};
    pub(crate) use loom::sync::Arc;
    pub(crate) use loom::sync::atomic::{AtomicUsize, Ordering};

    #[inline]
    pub(crate) fn wait() {
        loom::thread::yield_now();
    }
}

#[cfg(not(feature = "loom"))]
mod sync {
    pub(crate) use std::cell::UnsafeCell;
    pub(crate) use std::sync::Arc;
    pub(crate) use std::sync::atomic::{AtomicUsize, Ordering};

    pub(crate) type ConstPtr<T> = *const T;
    pub(crate) type MutPtr<T> = *mut T;

    #[inline]
    pub(crate) fn wait() {
        core::hint::spin_loop();
    }
}

use sync::{Arc, AtomicUsize, Ordering, UnsafeCell};

// Match crossbeam/rtrb's conservative x86_64 cache padding. On modern Intel
// cores, adjacent-line prefetch can make 64-byte isolation insufficient.
#[repr(C, align(128))]
struct CachePadded<T> {
    value: T,
}

impl<T> CachePadded<T> {
    const fn new(value: T) -> Self {
        Self { value }
    }
}

impl<T> Deref for CachePadded<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.value
    }
}

pub struct SpscQueue<
    T,
    const SIZE: usize,
    const READER_SEGMENTS: usize = 4,
    const WRITE_BLOCK_SIZE: usize = 64,
> {
    state: Arc<State<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>>,
}

pub struct Instance<
    T,
    const SIZE: usize,
    const READER_SEGMENTS: usize = 4,
    const WRITE_BLOCK_SIZE: usize = 64,
> {
    pub queue: SpscQueue<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>,
    pub writer: Writer<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>,
}

pub struct Endpoints<
    T,
    const SIZE: usize,
    const READER_SEGMENTS: usize = 4,
    const WRITE_BLOCK_SIZE: usize = 64,
> {
    pub queue: SpscQueue<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>,
    pub writer: Writer<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>,
    pub reader: Reader<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>,
}

pub struct Writer<
    T,
    const SIZE: usize,
    const READER_SEGMENTS: usize = 4,
    const WRITE_BLOCK_SIZE: usize = 64,
> {
    state: Arc<State<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>>,
    pos: usize,
    reader_segment_limit: usize,
    reader_segment_idx: usize,
}

pub struct Reader<
    T,
    const SIZE: usize,
    const READER_SEGMENTS: usize = 4,
    const WRITE_BLOCK_SIZE: usize = 64,
> {
    state: Arc<State<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>>,
    pos: usize,
    cached_limit: usize,
    reader_segment_boundary: usize,
    reader_segment_idx: usize,
}

pub struct WriteSlot<
    'a,
    T,
    const SIZE: usize,
    const READER_SEGMENTS: usize = 4,
    const WRITE_BLOCK_SIZE: usize = 64,
> {
    writer: &'a mut Writer<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>,
    #[cfg(feature = "loom")]
    ptr: Option<sync::MutPtr<MaybeUninit<T>>>,
    #[cfg(not(feature = "loom"))]
    ptr: sync::MutPtr<MaybeUninit<T>>,
    pos: usize,
}

pub struct ReadView<
    'a,
    T,
    const SIZE: usize,
    const READER_SEGMENTS: usize = 4,
    const WRITE_BLOCK_SIZE: usize = 64,
> {
    #[cfg(feature = "loom")]
    ptr: sync::ConstPtr<MaybeUninit<T>>,
    #[cfg(not(feature = "loom"))]
    ptr: sync::ConstPtr<MaybeUninit<T>>,
    _lifetime: PhantomData<&'a T>,
}

#[repr(C)]
struct State<T, const SIZE: usize, const READER_SEGMENTS: usize, const WRITE_BLOCK_SIZE: usize> {
    buffer: [Slot<T>; SIZE],
    reader_counts: [CachePadded<AtomicUsize>; READER_SEGMENTS],
    write_block_limits: Box<[CachePadded<AtomicUsize>]>,
}

struct Slot<T> {
    value: UnsafeCell<MaybeUninit<T>>,
}

unsafe impl<T: Send> Send for Slot<T> {}
unsafe impl<T: Send> Sync for Slot<T> {}

impl<T> Slot<T> {
    #[inline(always)]
    fn new() -> Self {
        Self {
            value: UnsafeCell::new(MaybeUninit::uninit()),
        }
    }

    #[inline(always)]
    fn get_read(&self) -> sync::ConstPtr<MaybeUninit<T>> {
        #[cfg(feature = "loom")]
        {
            self.value.get()
        }

        #[cfg(not(feature = "loom"))]
        {
            self.value.get()
        }
    }

    #[inline(always)]
    fn get_write(&self) -> sync::MutPtr<MaybeUninit<T>> {
        #[cfg(feature = "loom")]
        {
            self.value.get_mut()
        }

        #[cfg(not(feature = "loom"))]
        {
            self.value.get()
        }
    }
}

impl<T, const SIZE: usize, const READER_SEGMENTS: usize, const WRITE_BLOCK_SIZE: usize>
    State<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>
{
    fn new() -> Self {
        SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::validate_parameters();

        Self {
            buffer: core::array::from_fn(|_| Slot::new()),
            reader_counts: core::array::from_fn(|index| {
                CachePadded::new(AtomicUsize::new(if index == 0 { 1 } else { 0 }))
            }),
            write_block_limits: (0
                ..SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::WRITE_BLOCK_COUNT)
                .map(|_| CachePadded::new(AtomicUsize::new(0)))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        }
    }
}

impl<T, const SIZE: usize, const READER_SEGMENTS: usize, const WRITE_BLOCK_SIZE: usize> Clone
    for SpscQueue<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>
{
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
        }
    }
}

impl<T, const SIZE: usize, const READER_SEGMENTS: usize, const WRITE_BLOCK_SIZE: usize>
    SpscQueue<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>
{
    pub const MASK: usize = SIZE - 1;
    pub const READER_SEGMENT_SIZE: usize = SIZE / READER_SEGMENTS;
    pub const READER_SEGMENT_MASK: usize = READER_SEGMENTS - 1;
    pub const READER_SEGMENT_SHIFT: usize = Self::READER_SEGMENT_SIZE.trailing_zeros() as usize;
    pub const WRITE_BLOCK_SIZE_VALUE: usize = WRITE_BLOCK_SIZE;
    pub const WRITE_BLOCK_MASK: usize = WRITE_BLOCK_SIZE - 1;
    pub const WRITE_BLOCK_COUNT: usize = SIZE / WRITE_BLOCK_SIZE;
    pub const WRITE_BLOCK_INDEX_MASK: usize = Self::WRITE_BLOCK_COUNT - 1;
    pub const WRITE_BLOCK_SHIFT: usize = WRITE_BLOCK_SIZE.trailing_zeros() as usize;

    pub const fn validate_parameters() {
        assert!(SIZE != 0 && SIZE.is_power_of_two());
        assert!(READER_SEGMENTS != 0 && READER_SEGMENTS.is_power_of_two());
        assert!(WRITE_BLOCK_SIZE != 0 && WRITE_BLOCK_SIZE.is_power_of_two());
        assert!(SIZE >= READER_SEGMENTS);
        assert!(SIZE >= WRITE_BLOCK_SIZE);
        assert!(SIZE % WRITE_BLOCK_SIZE == 0);
    }

    #[inline(always)]
    const fn write_block_index(pos: usize) -> usize {
        (pos >> Self::WRITE_BLOCK_SHIFT) & Self::WRITE_BLOCK_INDEX_MASK
    }
}

impl<T, const SIZE: usize, const READER_SEGMENTS: usize, const WRITE_BLOCK_SIZE: usize>
    SpscQueue<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>
where
    T: Copy + Send + 'static,
{
    pub fn create_queue() -> Self {
        Self {
            state: Arc::new(State::new()),
        }
    }

    pub fn create() -> Instance<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE> {
        let queue = Self::create_queue();
        // SAFETY: create() constructs the unique writer endpoint for a fresh queue.
        let writer = unsafe { queue.get_writer() };
        Instance { queue, writer }
    }

    pub fn create_endpoints() -> Endpoints<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE> {
        let queue = Self::create_queue();
        // SAFETY: create_endpoints() constructs the unique endpoints for a fresh queue.
        let writer = unsafe { queue.get_writer() };
        let reader = unsafe { queue.get_reader() };
        Endpoints {
            queue,
            writer,
            reader,
        }
    }

    /// Creates a writer endpoint without defending against duplicate writers.
    ///
    /// # Safety
    ///
    /// Call this at most once for a queue. Using multiple writers for the same
    /// queue violates the SPSC contract and may race on slot storage.
    pub unsafe fn get_writer(&self) -> Writer<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE> {
        Writer {
            state: self.state.clone(),
            pos: 0,
            reader_segment_limit: Self::READER_SEGMENT_SIZE,
            reader_segment_idx: 0,
        }
    }

    /// Creates a reader endpoint without defending against duplicate readers.
    ///
    /// # Safety
    ///
    /// Call this at most once for a queue. The reader adopts the synthetic
    /// reader count installed at construction. Using multiple readers for the
    /// same queue violates the SPSC contract and may race on slot storage.
    pub unsafe fn get_reader(&self) -> Reader<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE> {
        Reader::new(self.state.clone(), 0, 0)
    }

    /// Compatibility spelling for obtaining the single SPSC reader.
    ///
    /// # Safety
    ///
    /// This has the same requirements as [`Self::get_reader`].
    pub unsafe fn subscribe(&self) -> Reader<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE> {
        // SAFETY: forwarded to the caller's subscribe safety contract.
        unsafe { self.get_reader() }
    }
}

impl<T, const SIZE: usize, const READER_SEGMENTS: usize, const WRITE_BLOCK_SIZE: usize>
    Writer<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>
where
    T: Copy + Send + 'static,
{
    #[inline(always)]
    pub fn try_write(&mut self, value: T) -> bool {
        if self.pos == self.reader_segment_limit && !self.handle_segment_transition() {
            return false;
        }

        let pos = self.pos;
        let ptr = self.state.buffer
            [pos & SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::MASK]
            .get_write();

        #[cfg(feature = "loom")]
        {
            // SAFETY: the current writer endpoint has exclusive write access
            // to this reserved slot until commit_write publishes it.
            unsafe { ptr.deref().write(value) };
        }

        #[cfg(not(feature = "loom"))]
        {
            // SAFETY: the current writer endpoint has exclusive write access
            // to this reserved slot until commit_write publishes it.
            unsafe { (*ptr).write(value) };
        }

        self.commit_write(pos + 1);
        true
    }

    #[inline(always)]
    pub fn try_allocate(
        &mut self,
    ) -> Option<WriteSlot<'_, T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>> {
        if self.pos == self.reader_segment_limit && !self.handle_segment_transition() {
            return None;
        }

        let pos = self.pos;
        let ptr = self.state.buffer
            [pos & SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::MASK]
            .get_write();

        Some(WriteSlot {
            writer: self,
            #[cfg(feature = "loom")]
            ptr: Some(ptr),
            #[cfg(not(feature = "loom"))]
            ptr,
            pos,
        })
    }

    #[inline(always)]
    fn commit_write(&mut self, commit_pos: usize) {
        self.pos = commit_pos;
        let block_idx = SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::write_block_index(
            commit_pos - 1,
        );
        // SAFETY: write_block_index masks by WRITE_BLOCK_COUNT - 1.
        let block_limit = unsafe { self.state.write_block_limits.get_unchecked(block_idx) };
        block_limit.store(commit_pos, Ordering::Release);
    }

    #[inline]
    fn handle_segment_transition(&mut self) -> bool {
        let next_idx = (self.reader_segment_idx + 1)
            & SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::READER_SEGMENT_MASK;

        if self.state.reader_counts[next_idx].load(Ordering::Acquire) != 0 {
            sync::wait();
            return false;
        }

        self.reader_segment_idx = next_idx;
        self.reader_segment_limit +=
            SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::READER_SEGMENT_SIZE;
        true
    }
}

impl<'a, T, const SIZE: usize, const READER_SEGMENTS: usize, const WRITE_BLOCK_SIZE: usize>
    WriteSlot<'a, T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>
where
    T: Copy + Send + 'static,
{
    #[inline(always)]
    pub fn write(mut self, value: T) {
        self.write_value(value);
        // SAFETY: write_value initialized the reserved slot before commit.
        unsafe { self.commit_initialized() };
    }

    #[inline(always)]
    pub fn write_with<F>(self, f: F)
    where
        F: FnOnce() -> T,
    {
        self.write(f());
    }

    /// Returns the reserved uninitialized slot.
    ///
    /// # Safety
    ///
    /// The caller must fully initialize the slot before calling
    /// [`Self::commit_initialized`]. Dropping the slot without committing is
    /// allowed and leaves the writer position unchanged.
    #[inline(always)]
    pub unsafe fn as_uninit_mut(&mut self) -> &mut MaybeUninit<T> {
        #[cfg(feature = "loom")]
        {
            let ptr = self.ptr.as_mut().expect("write slot already committed");
            // SAFETY: this WriteSlot is the unique mutable access to the
            // reserved slot until it is committed or dropped.
            unsafe { (*ptr).deref() }
        }

        #[cfg(not(feature = "loom"))]
        {
            // SAFETY: this WriteSlot is the unique mutable access to the
            // reserved slot until it is committed or dropped.
            unsafe { &mut *self.ptr }
        }
    }

    /// Publishes a slot initialized through [`Self::as_uninit_mut`].
    ///
    /// # Safety
    ///
    /// The reserved slot must have been fully initialized exactly once.
    #[inline(always)]
    #[allow(unused_mut)]
    pub unsafe fn commit_initialized(mut self) {
        #[cfg(feature = "loom")]
        {
            let _ = self.ptr.take();
        }
        self.writer.commit_write(self.pos + 1);
    }

    #[inline(always)]
    fn write_value(&mut self, value: T) {
        #[cfg(feature = "loom")]
        {
            let ptr = self.ptr.as_mut().expect("write slot already committed");
            // SAFETY: the slot is reserved exclusively by this writer guard.
            unsafe { (*ptr).deref().write(value) };
        }

        #[cfg(not(feature = "loom"))]
        {
            // SAFETY: the slot is reserved exclusively by this writer guard.
            unsafe { (*self.ptr).write(value) };
        }
    }
}

impl<T, const SIZE: usize, const READER_SEGMENTS: usize, const WRITE_BLOCK_SIZE: usize>
    Reader<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>
where
    T: Copy + Send + 'static,
{
    fn new(
        state: Arc<State<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>>,
        pos: usize,
        reader_segment_idx: usize,
    ) -> Self {
        let segment_base = (pos
            >> SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::READER_SEGMENT_SHIFT)
            << SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::READER_SEGMENT_SHIFT;

        Self {
            state,
            pos,
            cached_limit: 0,
            reader_segment_boundary: segment_base
                + SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::READER_SEGMENT_SIZE,
            reader_segment_idx,
        }
    }

    #[inline(always)]
    pub fn poll(&mut self) -> Option<T> {
        if !self.has_available_item() {
            return None;
        }

        if self.pos == self.reader_segment_boundary {
            self.handle_segment_transition();
        }

        let ptr = self.state.buffer
            [self.pos & SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::MASK]
            .get_read();

        let value = {
            #[cfg(feature = "loom")]
            {
                // SAFETY: poll only reads below the acquire-loaded write position.
                unsafe { *ptr.deref().assume_init_ref() }
            }

            #[cfg(not(feature = "loom"))]
            {
                // SAFETY: poll only reads below the acquire-loaded write position.
                unsafe { *(*ptr).assume_init_ref() }
            }
        };

        self.pos += 1;
        Some(value)
    }

    /// Returns a transient view into the next readable slot.
    ///
    /// This advances the reader position immediately. The segment containing
    /// the returned value is still protected until a later poll crosses the
    /// segment boundary, so there is no per-view drop work. Safe Rust keeps the
    /// view tied to this reader borrow; callers using unsafe escape hatches
    /// must finish processing it before polling again.
    #[inline(always)]
    pub fn poll_view(
        &mut self,
    ) -> Option<ReadView<'_, T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>> {
        if !self.has_available_item() {
            return None;
        }

        if self.pos == self.reader_segment_boundary {
            self.handle_segment_transition();
        }

        let ptr = self.state.buffer
            [self.pos & SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::MASK]
            .get_read();
        self.pos += 1;

        Some(ReadView {
            ptr,
            _lifetime: PhantomData,
        })
    }
}

impl<T, const SIZE: usize, const READER_SEGMENTS: usize, const WRITE_BLOCK_SIZE: usize>
    Reader<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>
{
    #[inline(always)]
    fn has_available_item(&mut self) -> bool {
        if self.pos < self.cached_limit {
            return true;
        }

        let pos = self.pos;
        let block_idx =
            SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::write_block_index(pos);
        // SAFETY: write_block_index masks by WRITE_BLOCK_COUNT - 1.
        let block_limit = unsafe { self.state.write_block_limits.get_unchecked(block_idx) }
            .load(Ordering::Acquire);
        if block_limit > pos {
            self.cached_limit = block_limit;
            return true;
        }

        false
    }

    #[inline]
    fn handle_segment_transition(&mut self) {
        let prev = self.reader_segment_idx;
        let next = (prev + 1)
            & SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::READER_SEGMENT_MASK;

        self.state.reader_counts[next].fetch_add(1, Ordering::Relaxed);
        self.state.reader_counts[prev].fetch_sub(1, Ordering::Release);

        self.reader_segment_idx = next;
        self.reader_segment_boundary +=
            SpscQueue::<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>::READER_SEGMENT_SIZE;
    }
}

impl<T, const SIZE: usize, const READER_SEGMENTS: usize, const WRITE_BLOCK_SIZE: usize> Deref
    for ReadView<'_, T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>
where
    T: Copy + Send + 'static,
{
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        #[cfg(feature = "loom")]
        {
            // SAFETY: poll_view only creates a view for an initialized slot
            // below the acquire-loaded write position.
            unsafe { self.ptr.deref().assume_init_ref() }
        }

        #[cfg(not(feature = "loom"))]
        {
            // SAFETY: poll_view only creates a view for an initialized slot
            // below the acquire-loaded write position.
            unsafe { (*self.ptr).assume_init_ref() }
        }
    }
}

impl<T, const SIZE: usize, const READER_SEGMENTS: usize, const WRITE_BLOCK_SIZE: usize> Drop
    for Reader<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>
{
    fn drop(&mut self) {
        self.state.reader_counts[self.reader_segment_idx].fetch_sub(1, Ordering::Release);
    }
}

impl<T, const SIZE: usize, const READER_SEGMENTS: usize, const WRITE_BLOCK_SIZE: usize>
    core::fmt::Debug for SpscQueue<T, SIZE, READER_SEGMENTS, WRITE_BLOCK_SIZE>
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SpscQueue")
            .field("size", &SIZE)
            .field("reader_segments", &READER_SEGMENTS)
            .field("write_block_size", &WRITE_BLOCK_SIZE)
            .field("write_block_count", &Self::WRITE_BLOCK_COUNT)
            .finish_non_exhaustive()
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod layout_tests {
    use super::*;
    use core::mem::{align_of, size_of};

    #[test]
    fn shared_atomic_fields_are_cache_padded() {
        assert_eq!(align_of::<CachePadded<AtomicUsize>>(), 128);
        assert_eq!(size_of::<CachePadded<AtomicUsize>>(), 128);
    }

    #[test]
    fn state_places_reader_counts_and_write_block_limits_on_distinct_lines() {
        let state = State::<u64, 16, 4, 4>::new();
        let line = align_of::<CachePadded<AtomicUsize>>();

        let count0 = &state.reader_counts[0] as *const _ as usize;
        let count1 = &state.reader_counts[1] as *const _ as usize;
        let count2 = &state.reader_counts[2] as *const _ as usize;
        let count3 = &state.reader_counts[3] as *const _ as usize;

        assert_eq!(count0 % line, 0);
        assert_eq!(count1 % line, 0);
        assert_eq!(count2 % line, 0);
        assert_eq!(count3 % line, 0);

        assert_eq!(count1 - count0, line);
        assert_eq!(count2 - count1, line);
        assert_eq!(count3 - count2, line);

        for block_limit in state.write_block_limits.iter() {
            let addr = block_limit as *const _ as usize;
            assert_eq!(addr % line, 0);
        }
    }
}
