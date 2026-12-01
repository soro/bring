//! Bounded work sharing with per-endpoint completion masks.
//!
//! A relaxed CAS assigns each ticket once. A producer owns its slot until it
//! release-publishes its completion bit. A consumer acquires that bit and owns
//! the slot until it release-publishes its own bit. Endpoints keep the
//! contiguous range of tickets certified by their latest scan. Claims are
//! FIFO; concurrent calls may return in a different order.
//!
//! [`MpmcQueue`] selects automatic rotation. Choose [`ManualResetMpmcQueue`] to
//! reset an empty, quiescent queue on the application's schedule.
//!
//! # Configuration
//!
//! - `T` is a `Copy` payload. Moving endpoints between threads requires `T: Send`.
//! - `C` is the power-of-two capacity in items.
//! - `P` and `N` count producer and consumer endpoints respectively. Both
//!   must be at least one. Each endpoint has its own completion row.
//! - `B` is the number of tickets tracked by each completion mask. Choose a
//!   power of two up to `min(32, C)`, or zero (the default) for that maximum.
//! - `L`, on the rotating queue, is the epoch length in complete laps of
//!   `C` tickets per side. Zero (the default) selects the largest number of
//!   laps representable by the ticket counter and the completion tags.
//!   Explicit values must fit the same limit.
//!
//! # Payload ownership
//!
//! Construct each value before calling `try_push` and process it after
//! `try_pop` returns. A panic in either piece of caller code cannot leave a
//! ticket unfinished. An abandoned write claim would prevent consumers from
//! passing that ticket, so neither operation calls user code while holding a
//! claim. `Copy` payloads also allow endpoints to drop with unread slots.

use crate::{EndpointTypes, ReaderOf, WriterOf};
use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, TryLockError};

/// A write keeps the original value on every failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryPushError<T> {
    /// The slot is awaiting its previous consumer's release, or an epoch is waiting to drain.
    Unavailable(T),
    /// Another endpoint won the claim, or cursor rotation needs a retry.
    Contended(T),
    /// The maintained queue reached its ticket limit. Drain and reset it.
    Exhausted(T),
}

/// Why a consumer's attempt ended without taking an item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryPopError {
    /// The next item has not been published, or the final readers of an epoch
    /// are still releasing their slots.
    Unavailable,
    /// Another endpoint won the claim, or cursor rotation needs a retry.
    Contended,
    /// The maintained queue reached its ticket limit.
    Exhausted,
}

#[repr(align(64))]
struct Line<T>(T);

#[derive(Default)]
struct CursorPair {
    write: Line<AtomicU64>,
    read: Line<AtomicU64>,
}

impl<T: Default> Default for Line<T> {
    fn default() -> Self {
        Self(T::default())
    }
}

impl CursorPair {
    fn reset(&self) {
        self.write.0.store(0, Ordering::Relaxed);
        self.read.0.store(0, Ordering::Relaxed);
    }
}

const WORDS_PER_LINE: usize = 8;

// A row belongs to one endpoint. Adjacent rows begin on different cache lines.
// Two consecutive banks hold the previous lap's suffix and the new lap's prefix.
struct CompletionRows {
    lines: Box<[Line<[AtomicU64; WORDS_PER_LINE]>]>,
    lines_per_row: usize,
}

impl CompletionRows {
    fn new(participants: usize, words_per_row: usize) -> Self {
        let lines_per_row = words_per_row.div_ceil(WORDS_PER_LINE);
        let line_count = participants
            .checked_mul(lines_per_row)
            .expect("too many completion words");
        let lines = (0..line_count)
            .map(|_| Line(std::array::from_fn(|_| AtomicU64::new(0))))
            .collect();
        Self {
            lines,
            lines_per_row,
        }
    }

    fn word(&self, participant: usize, index: usize) -> &AtomicU64 {
        &self.lines[participant * self.lines_per_row + index / WORDS_PER_LINE].0
            [index % WORDS_PER_LINE]
    }

    fn acquire_mask(&self, index: usize, lap: u64, block_size: usize, full_mask: u32) -> u32 {
        let mut observed = 0;
        for row in self.lines.chunks_exact(self.lines_per_row) {
            let word =
                row[index / WORDS_PER_LINE].0[index % WORDS_PER_LINE].load(Ordering::Acquire);
            if word >> block_size == lap {
                observed |= word as u32 & full_mask;
            }
        }
        observed
    }

    fn clear(&self) {
        for line in &self.lines {
            for word in &line.0 {
                word.store(0, Ordering::Relaxed);
            }
        }
    }

    fn participant_count(&self) -> usize {
        self.lines.len() / self.lines_per_row
    }
}

#[repr(align(64))]
struct Payload<T, const C: usize>([UnsafeCell<MaybeUninit<T>>; C]);

// SAFETY: Access to each slot is exclusive to the producer or consumer
// owning its ticket. The ready and released masks order successive owners.
// No reference to a payload escapes a queue operation. Cross-thread transfer
// of its value requires T: Send, without granting concurrent shared access.
unsafe impl<T: Send, const C: usize> Sync for Payload<T, C> {}

struct Bindings {
    active: usize,
    counts: Box<[usize]>,
}

struct State<T, const C: usize, const B: usize> {
    payload: Box<Payload<T, C>>,
    ready: CompletionRows,
    released: CompletionRows,
    pairs: Box<[CursorPair]>,
    // Only the automatic variant allocates bookkeeping for rotations.
    bindings: Option<Box<Mutex<Bindings>>>,
}

impl<T, const C: usize, const B: usize> State<T, C, B> {
    const BLOCK: usize = if B == 0 {
        if C < 32 { C } else { 32 }
    } else {
        B
    };
    const VALID: () = {
        assert!(C.is_power_of_two(), "capacity must be a power of two");
        assert!(
            Self::BLOCK.is_power_of_two() && Self::BLOCK <= 32 && Self::BLOCK <= C,
            "block size must be a power of two up to min(32, capacity)"
        );
    };
    const WORDS: usize = 2 * (C / Self::BLOCK);
    const FULL_MASK: u32 = ((1_u64 << Self::BLOCK) - 1) as u32;
    const TICKET_LIMIT: u64 = {
        let max_tag = u64::MAX >> Self::BLOCK;
        let max_laps = u64::MAX / C as u64;
        (if max_tag < max_laps {
            max_tag
        } else {
            max_laps
        }) * C as u64
    };

    fn new(writers: usize, readers: usize, rotating: bool) -> Self {
        let () = Self::VALID;
        assert!(
            writers != 0 && readers != 0,
            "at least one producer and consumer required"
        );
        let endpoints = writers.checked_add(readers).expect("too many endpoints");
        let pair_count = if rotating {
            endpoints.checked_add(1).expect("too many cursor pairs")
        } else {
            1
        };
        let bindings = rotating.then(|| {
            let mut counts = vec![0; pair_count].into_boxed_slice();
            counts[0] = endpoints;
            Box::new(Mutex::new(Bindings { active: 0, counts }))
        });
        // SAFETY: Payload is an aligned array of UnsafeCell<MaybeUninit<T>>.
        // Uninitialized slot bytes are valid, and allocating directly on the
        // heap avoids creating a capacity-sized temporary array on the stack.
        let payload = unsafe { Box::new_uninit().assume_init() };
        Self {
            payload,
            ready: CompletionRows::new(writers, Self::WORDS),
            released: CompletionRows::new(readers, Self::WORDS),
            pairs: (0..pair_count).map(|_| CursorPair::default()).collect(),
            bindings,
        }
    }

    fn word_index(ticket: u64) -> usize {
        (ticket / Self::BLOCK as u64) as usize & (Self::WORDS - 1)
    }

    fn acquire(&self, rows: &CompletionRows, ticket: u64) -> u32 {
        rows.acquire_mask(
            Self::word_index(ticket),
            ticket / C as u64,
            Self::BLOCK,
            Self::FULL_MASK,
        )
    }

    #[cold]
    fn advance_epoch(&self, bound: &mut usize, limit: u64) -> TryPopError {
        let mutex = self.bindings.as_ref().expect("rotating queue");
        let mut bindings = match mutex.try_lock() {
            Ok(bindings) => bindings,
            Err(TryLockError::WouldBlock) => return TryPopError::Contended,
            Err(TryLockError::Poisoned(error)) => error.into_inner(),
        };
        if *bound == bindings.active {
            let current = &self.pairs[*bound];
            if current.read.0.load(Ordering::Relaxed) != limit {
                return TryPopError::Unavailable;
            }
            // The final ticket may have been claimed while an earlier reader
            // is still copying a value. Acquire the releases of the entire lap.
            for block in (limit - C as u64..limit).step_by(Self::BLOCK) {
                if self.acquire(&self.released, block) != Self::FULL_MASK {
                    return TryPopError::Unavailable;
                }
            }
            let next = bindings
                .counts
                .iter()
                .position(|&count| count == 0)
                .expect("one more cursor pair than endpoint bindings");
            self.pairs[next].reset();
            self.ready.clear();
            self.released.clear();
            bindings.active = next;
        }
        // An idle or dropped endpoint keeps its old pair saturated. Until its
        // binding moves, even a stale scan can only CAS against that old pair.
        bindings.counts[*bound] -= 1;
        *bound = bindings.active;
        bindings.counts[*bound] += 1;
        TryPopError::Contended
    }
}

struct Progress {
    claim_end: u64,
    word: u64,
    target: NonNull<AtomicU64>,
}

impl Default for Progress {
    fn default() -> Self {
        Self {
            claim_end: 0,
            word: 0,
            target: NonNull::dangling(),
        }
    }
}

// SAFETY: The cached pointer refers to the Arc-owned completion matrix,
// whose allocation is fixed throughout the lifetime of the endpoint. Moving
// the endpoint transfers exclusive access to this participant's local state.
unsafe impl Send for Progress {}

/// One uniquely owned producer or consumer. Each method requires exclusive
/// access to its endpoint; different endpoints can run concurrently.
#[repr(align(64))]
pub struct Endpoint<
    T: Copy,
    const C: usize,
    const B: usize,
    const LAPS: u64,
    const ROTATING: bool,
    const WRITE: bool,
> {
    state: Arc<State<T, C, B>>,
    row: usize,
    pair: usize,
    progress: Progress,
}

impl<T: Copy, const C: usize, const B: usize, const L: u64, const R: bool, const W: bool>
    Endpoint<T, C, B, L, R, W>
{
    const LIMIT: u64 = if L == 0 {
        State::<T, C, B>::TICKET_LIMIT
    } else {
        assert!(
            L <= State::<T, C, B>::TICKET_LIMIT / C as u64,
            "epoch exceeds ticket range"
        );
        L * C as u64
    };

    fn new(state: &Arc<State<T, C, B>>, row: usize) -> Self {
        Self {
            state: Arc::clone(state),
            row,
            pair: 0,
            progress: Progress::default(),
        }
    }

    #[inline]
    fn claim(&mut self) -> Result<u64, TryPopError> {
        let state = &self.state;
        let block = State::<T, C, B>::BLOCK as u64;
        let pair = &state.pairs[self.pair];
        let cursor = if W { &pair.write.0 } else { &pair.read.0 };
        let ticket = cursor.load(Ordering::Relaxed);
        if ticket >= self.progress.claim_end {
            if ticket == Self::LIMIT {
                if R {
                    let old_pair = self.pair;
                    let reason = state.advance_epoch(&mut self.pair, Self::LIMIT);
                    if self.pair != old_pair {
                        self.progress = Progress::default();
                    }
                    return Err(reason);
                }
                return Err(TryPopError::Exhausted);
            }
            let start = ticket & !(block - 1);
            let end = if W && ticket < C as u64 {
                start + block
            } else {
                let mask = if W {
                    state.acquire(&state.released, ticket - C as u64)
                } else {
                    state.acquire(&state.ready, ticket)
                };
                ticket + (mask >> (ticket % block)).trailing_ones() as u64
            };
            if ticket == end {
                return Err(TryPopError::Unavailable);
            }
            if self.progress.claim_end <= start {
                let rows = if W { &state.ready } else { &state.released };
                self.progress.word = (ticket / C as u64) << block;
                self.progress.target =
                    NonNull::from(rows.word(self.row, State::<T, C, B>::word_index(ticket)));
            }
            self.progress.claim_end = end;
        }
        // The row acquires above transfer slot access. The CAS only grants a
        // unique ticket inside that certified prefix.
        cursor
            .compare_exchange(ticket, ticket + 1, Ordering::Relaxed, Ordering::Relaxed)
            .map_err(|_| TryPopError::Contended)
    }

    #[inline]
    fn complete(&mut self, ticket: u64) {
        self.progress.word |= 1_u64 << (ticket % State::<T, C, B>::BLOCK as u64);
        // SAFETY: A successful claim always set the target for this block, or
        // reused a prefix for which it was already set. Only this endpoint
        // writes the row, and it holds the allocation alive.
        unsafe { self.progress.target.as_ref() }.store(self.progress.word, Ordering::Release);
    }
}

impl<T: Copy, const C: usize, const B: usize, const L: u64, const R: bool>
    Endpoint<T, C, B, L, R, true>
{
    /// Attempts to claim the next write ticket and publish `value`.
    /// Every [error](TryPushError) returns the offered value so the caller can retry.
    #[inline]
    pub fn try_push(&mut self, value: T) -> Result<(), TryPushError<T>> {
        let ticket = self.claim().map_err(|reason| match reason {
            TryPopError::Unavailable => TryPushError::Unavailable(value),
            TryPopError::Contended => TryPushError::Contended(value),
            TryPopError::Exhausted => TryPushError::Exhausted(value),
        })?;
        let slot = &self.state.payload.0[ticket as usize & (C - 1)];
        // SAFETY: The claim is exclusive and acquired the prior reader's
        // release for this slot (or this is its first use).
        unsafe { slot.get().write(MaybeUninit::new(value)) };
        self.complete(ticket);
        Ok(())
    }
}

impl<T: Copy, const C: usize, const B: usize, const L: u64, const R: bool>
    Endpoint<T, C, B, L, R, false>
{
    /// Attempts to take the next item in ticket order and releases its slot
    /// before returning the value. Only one consumer can take each item.
    /// See [`TryPopError`] for the reasons an attempt can fail.
    #[inline]
    pub fn try_pop(&mut self) -> Result<T, TryPopError> {
        let ticket = self.claim()?;
        let slot = &self.state.payload.0[ticket as usize & (C - 1)];
        // SAFETY: The ready bit was acquired before claiming this initialized
        // slot, and no producer can reuse it until after our release.
        let value = unsafe { (*slot.get()).assume_init_read() };
        self.complete(ticket);
        Ok(value)
    }
}

/// A work-sharing queue with automatic cursor rotation. Move one endpoint to
/// each worker. See the [capacity, endpoint counts, block size, and epoch length](self#configuration).
pub struct RotatingMaskedMpmcQueue<
    T: Copy,
    const C: usize,
    const P: usize,
    const N: usize,
    const B: usize = 0,
    const L: u64 = 0,
> {
    /// The `P` producer endpoints. Each can [publish an item](Endpoint::try_push).
    pub writers: [WriterOf<Self>; P],
    /// The `N` consumer endpoints. Each can [take the next item](Endpoint::try_pop).
    pub readers: [ReaderOf<Self>; N],
}

impl<T: Copy, const C: usize, const P: usize, const N: usize, const B: usize, const L: u64>
    EndpointTypes for RotatingMaskedMpmcQueue<T, C, P, N, B, L>
{
    type Writer = Endpoint<T, C, B, L, true, true>;
    type Reader = Endpoint<T, C, B, L, true, false>;
}

/// The standard work-sharing queue rotates its cursors automatically.
#[doc(inline)]
pub use RotatingMaskedMpmcQueue as MpmcQueue;

/// The endpoint bundle returned by [`MpmcQueue::create`].
pub use RotatingMaskedMpmcQueue as Endpoints;

impl<T: Copy, const C: usize, const P: usize, const N: usize, const B: usize, const L: u64>
    RotatingMaskedMpmcQueue<T, C, P, N, B, L>
{
    /// Maximum number of tickets per side before rotation.
    pub const TICKET_LIMIT: u64 = Endpoint::<T, C, B, L, true, true>::LIMIT;

    /// Allocates an empty ring and creates all producer and consumer endpoints.
    pub fn create() -> Self {
        let _ = Self::TICKET_LIMIT;
        let state = Arc::new(State::new(P, N, true));
        Self {
            writers: std::array::from_fn(|row| Endpoint::new(&state, row)),
            readers: std::array::from_fn(|row| Endpoint::new(&state, row)),
        }
    }
}

/// A work-sharing queue with finite ticket space and an explicit reset at a
/// synchronized empty point. See the [capacity, endpoint counts, and block size](self#configuration).
pub struct MaskedMpmcQueue<
    T: Copy,
    const C: usize,
    const P: usize,
    const N: usize,
    const B: usize = 0,
> {
    /// The `P` [producers](Endpoint::try_push). Collect them again for a quiescent reset.
    pub writers: [WriterOf<Self>; P],
    /// The `N` [consumers](Endpoint::try_pop). Collect them again for a quiescent reset.
    pub readers: [ReaderOf<Self>; N],
}

/// A work-sharing queue with caller-scheduled quiescent reset.
#[doc(inline)]
pub use MaskedMpmcQueue as ManualResetMpmcQueue;

impl<T: Copy, const C: usize, const P: usize, const N: usize, const B: usize> EndpointTypes
    for MaskedMpmcQueue<T, C, P, N, B>
{
    type Writer = Endpoint<T, C, B, 0, false, true>;
    type Reader = Endpoint<T, C, B, 0, false, false>;
}

impl<T: Copy, const C: usize, const P: usize, const N: usize, const B: usize>
    MaskedMpmcQueue<T, C, P, N, B>
{
    /// Maximum number of tickets per side between resets.
    pub const TICKET_LIMIT: u64 = Endpoint::<T, C, B, 0, false, true>::LIMIT;

    /// Allocates an empty ring and creates all endpoints needed for
    /// [`try_reset_quiescent`](Self::try_reset_quiescent).
    pub fn create() -> Self {
        let state = Arc::new(State::new(P, N, false));
        Self {
            writers: std::array::from_fn(|row| Endpoint::new(&state, row)),
            readers: std::array::from_fn(|row| Endpoint::new(&state, row)),
        }
    }

    /// Reset ticket numbers and clear every cached range. Taking `&mut self`
    /// synchronizes access to the returned handles; mixed or incomplete
    /// bundles are rejected without changing their queues.
    pub fn try_reset_quiescent(&mut self) -> bool {
        let Some(first) = self.writers.first() else {
            return false;
        };
        let state = &first.state;
        if state.ready.participant_count() != P
            || state.released.participant_count() != N
            || !self.writers.iter().all(|ep| Arc::ptr_eq(state, &ep.state))
            || !self.readers.iter().all(|ep| Arc::ptr_eq(state, &ep.state))
        {
            return false;
        }
        let pair = &state.pairs[0];
        if pair.write.0.load(Ordering::Relaxed) != pair.read.0.load(Ordering::Relaxed) {
            return false;
        }
        state.ready.clear();
        state.released.clear();
        pair.reset();
        for ep in &mut self.writers {
            ep.progress = Progress::default();
        }
        for ep in &mut self.readers {
            ep.progress = Progress::default();
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn final_ticket_and_quiescent_reset() {
        type Q = MaskedMpmcQueue<u32, 4, 2, 2, 2>;
        let mut q = Q::create();
        let end = Q::TICKET_LIMIT;
        assert_eq!(end, u64::MAX - 3);
        // Seed an empty ring at the start of its true last lap.
        let begin = end - 4;
        let state = &q.writers[0].state;
        state.pairs[0].write.0.store(begin, Ordering::Relaxed);
        state.pairs[0].read.0.store(begin, Ordering::Relaxed);
        for ticket in (begin - 4..begin).step_by(2) {
            let word = ((ticket / 4) << 2) | 3;
            state
                .released
                .word(0, State::<u32, 4, 2>::word_index(ticket))
                .store(word, Ordering::Release);
        }
        for i in 0..4 {
            assert_eq!(q.writers[i % 2].try_push(i as u32), Ok(()));
        }
        assert_eq!(q.writers[1].try_push(90), Err(TryPushError::Exhausted(90)));
        assert!(!q.try_reset_quiescent());
        for i in 0..4 {
            assert_eq!(q.readers[i % 2].try_pop(), Ok(i as u32));
        }
        assert_eq!(q.readers[0].try_pop(), Err(TryPopError::Exhausted));
        assert!(q.try_reset_quiescent());
        assert_eq!(q.writers[1].try_push(19), Ok(()));
        assert_eq!(q.readers[0].try_pop(), Ok(19));
    }

    #[test]
    fn rotating_waits_for_completion_after_the_last_claim() {
        let mut q = RotatingMaskedMpmcQueue::<u32, 4, 2, 2, 2, 1>::create();
        for i in 0..4 {
            q.writers[0].try_push(i).unwrap();
        }
        // A preempted reader can hold ticket zero while other consumers
        // finish every later ticket. Its release is required for rotation.
        let ticket = q.readers[0].claim().unwrap();
        for i in 1..4 {
            assert_eq!(q.readers[1].try_pop(), Ok(i));
        }
        assert_eq!(
            q.writers[1].try_push(10),
            Err(TryPushError::Unavailable(10))
        );
        let slot = &q.readers[0].state.payload.0[0];
        // SAFETY: This test owns the read claim on ticket zero.
        assert_eq!(unsafe { (*slot.get()).assume_init_read() }, 0);
        q.readers[0].complete(ticket);
        assert_eq!(q.writers[1].try_push(10), Err(TryPushError::Contended(10)));
        q.writers[1].try_push(10).unwrap();
        assert_eq!(q.readers[0].try_pop(), Err(TryPopError::Contended));
        assert_eq!(q.readers[0].try_pop(), Ok(10));
    }

    #[test]
    fn ready_prefix_cannot_jump_an_unpublished_claim() {
        let mut q = MaskedMpmcQueue::<u32, 8, 2, 2, 4>::create();
        q.writers[0].try_push(0).unwrap();
        let held = q.writers[1].claim().unwrap();
        assert_eq!(held, 1);
        q.writers[0].try_push(2).unwrap();
        assert_eq!(q.readers[0].try_pop(), Ok(0));
        assert_eq!(q.readers[1].try_pop(), Err(TryPopError::Unavailable));
        let slot = &q.writers[1].state.payload.0[1];
        // SAFETY: This test owns the write claim on ticket one.
        unsafe { slot.get().write(MaybeUninit::new(1)) };
        q.writers[1].complete(held);
        assert_eq!(q.readers[1].try_pop(), Ok(1));
        assert_eq!(q.readers[0].try_pop(), Ok(2));
    }
}
