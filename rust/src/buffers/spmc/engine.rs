use super::arena::{Arena, HEADER};
use super::publication::{CacheLine, Frame, Publication};
use crate::EndpointTypes;
use std::marker::PhantomData;
use std::slice;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};

const CLOSED: usize = 1 << (usize::BITS - 1);

struct Segment<P> {
    pins: CacheLine<AtomicUsize>,
    publication: P,
}

struct State<const B: usize, const S: usize, P> {
    segments: Box<[Segment<P>; S]>,
    registrations: CacheLine<AtomicUsize>,
    arena: Arena,
}

impl<const B: usize, const S: usize, P: Publication> State<B, S, P> {
    fn base(&self, segment: usize) -> *mut u8 {
        self.arena.segment(segment * P::segment_stride(B / S))
    }

    fn release_pin(&self, segment: usize) {
        self.segments[segment].pins.0.fetch_sub(1, Release);
    }
}

/// Common factory for [packed](super::SizeWeightedSpmcByteRing) and
/// [inline-header](super::InlineHeaderSpmcByteRing) broadcast byte rings.
/// Use the named aliases to select the publication policy.
pub struct Ring<const B: usize, const S: usize, P>(PhantomData<P>);

impl<const B: usize, const S: usize, P: Publication> EndpointTypes for Ring<B, S, P> {
    type Writer = Writer<B, S, P>;
    type Reader = Reader<B, S, P>;
}

impl<const B: usize, const S: usize, P: Publication> Ring<B, S, P> {
    /// Total logical bytes for headers and payloads.
    pub const CAPACITY: usize = B;
    /// Logical bytes per segment.
    pub const SEGMENT_SIZE: usize = B / S;
    /// Largest payload that fits in an empty segment after its four-byte header.
    pub const MAX_RECORD_SIZE: usize = Self::SEGMENT_SIZE - HEADER;

    /// Returns the only [`Writer`] and a cloneable [`Subscriptions`] handle.
    /// Each reader joins at the tail observed during registration.
    pub fn create() -> (Writer<B, S, P>, Subscriptions<B, S, P>) {
        const {
            assert!(S >= 2 && S.is_power_of_two() && B.is_multiple_of(S));
            assert!(B / S >= HEADER && B / S < u32::MAX as usize);
        }
        let segments: Box<[_]> = (0..S)
            .map(|i| Segment {
                pins: CacheLine(AtomicUsize::new(if i == 0 { 0 } else { CLOSED })),
                publication: P::default(),
            })
            .collect();
        let arena_size = P::segment_stride(B / S)
            .checked_mul(S)
            .expect("arena size overflow");
        let state = Arc::new(State {
            segments: segments.try_into().ok().unwrap(),
            registrations: CacheLine(AtomicUsize::new(0)),
            arena: Arena::new(arena_size),
        });
        (
            Writer {
                state: state.clone(),
                segment: 0,
                offset: 0,
                cursor: Default::default(),
            },
            Subscriptions { state },
        )
    }
}

/// Sole producer. Each successful write publishes one complete record.
#[repr(align(64))]
pub struct Writer<const B: usize, const S: usize, P: Publication> {
    state: Arc<State<B, S, P>>,
    segment: usize,
    offset: usize,
    cursor: P::WriterCursor,
}

impl<const B: usize, const S: usize, P: Publication> Writer<B, S, P> {
    fn advance_segment(&mut self) -> bool {
        let next = (self.segment + 1) & (S - 1);
        let successor = &self.state.segments[next];
        if successor.pins.0.load(Acquire) != CLOSED {
            return false;
        }

        let current = &self.state.segments[self.segment];
        current.pins.0.fetch_or(CLOSED, AcqRel);
        // A closed, unpinned successor cannot gain a new reader until we open
        // it or publish the predecessor seal. The acquire orders its last borrow
        // before reset. Both release stores make the reset visible to new pins.
        unsafe { successor.publication.reset(self.state.base(next)) };
        successor.pins.0.store(0, Release);
        unsafe {
            current
                .publication
                .seal(self.state.base(self.segment), self.offset)
        };
        self.segment = next;
        self.offset = 0;
        self.cursor = Default::default();
        true
    }

    /// Fills and immediately publishes one record. Returns `false` without
    /// invoking `fill` if the record is too large or a reader prevents reuse.
    /// Fill the entire payload. The slice can contain bytes from a previous
    /// record. If the callback panics, the record remains unpublished.
    #[must_use = "false means the record was not published"]
    pub fn try_write_with(&mut self, len: usize, fill: impl FnOnce(&mut [u8])) -> bool {
        let max = Ring::<B, S, P>::MAX_RECORD_SIZE;
        if len > max || (self.offset > max - len && !self.advance_segment()) {
            return false;
        }
        let base = self.state.base(self.segment);
        // SAFETY: the check above bounds exactly these initialized bytes within
        // the active segment. Only this writer can reach unpublished payload.
        // An inline reader may inspect the preceding header, never this payload.
        // The closure cannot retain the borrow past publication.
        fill(unsafe { slice::from_raw_parts_mut(base.add(self.offset + HEADER), len) });

        let next = P::next_offset(self.offset, len);
        // SAFETY: the payload borrow ended, and next is its checked frame end.
        unsafe {
            self.state.segments[self.segment].publication.publish(
                base,
                self.offset,
                len,
                next,
                &mut self.cursor,
            )
        };
        self.offset = next;
        true
    }

    /// Copies and publishes one record. Returns `false` if its length exceeds
    /// [`MAX_RECORD_SIZE`](Ring::MAX_RECORD_SIZE) or a reader prevents segment reuse.
    #[must_use = "false means the record was not published"]
    pub fn try_write(&mut self, bytes: &[u8]) -> bool {
        self.try_write_with(bytes.len(), |out| out.copy_from_slice(bytes))
    }
}

/// Cloneable registration handle. Holding it alone does not pin any segment.
pub struct Subscriptions<const B: usize, const S: usize, P> {
    state: Arc<State<B, S, P>>,
}

impl<const B: usize, const S: usize, P> Clone for Subscriptions<B, S, P> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
        }
    }
}

impl<const B: usize, const S: usize, P: Publication> Subscriptions<B, S, P> {
    /// Pins an open segment and starts at a tail observed during the call. A
    /// racing registration or handoff can return `None` and the caller may retry.
    pub fn try_subscribe(&self) -> Option<Reader<B, S, P>> {
        // Bound all outstanding pins, including registrations in progress, so
        // the low bits cannot overflow into CLOSED during any transfer.
        let total = &self.state.registrations.0;
        let n = total.load(Relaxed);
        if n == CLOSED - 1 || total.compare_exchange(n, n + 1, Relaxed, Relaxed).is_err() {
            return None;
        }
        for (index, segment) in self.state.segments.iter().enumerate() {
            let pins = &segment.pins.0;
            let count = pins.load(Relaxed);
            if count & CLOSED == 0
                && pins
                    .compare_exchange(count, count + 1, Acquire, Relaxed)
                    .is_ok()
            {
                // Acquiring the pin fixes this incarnation, even if the writer
                // wrapped between the relaxed load and the compare-exchange.
                let (offset, cursor) = unsafe { segment.publication.join(self.state.base(index)) };
                return Some(Reader {
                    state: self.state.clone(),
                    segment: index,
                    offset,
                    cursor,
                });
            }
        }
        total.fetch_sub(1, Relaxed);
        None
    }
}

/// One subscriber. Dropping it releases the current segment pin.
#[repr(align(64))]
pub struct Reader<const B: usize, const S: usize, P: Publication> {
    state: Arc<State<B, S, P>>,
    segment: usize,
    offset: usize,
    cursor: P::ReaderCursor,
}

impl<const B: usize, const S: usize, P: Publication> Reader<B, S, P> {
    fn observe(&mut self) -> Frame {
        // SAFETY: this reader owns a pin on segment, at a known frame boundary.
        unsafe {
            self.state.segments[self.segment].publication.observe(
                self.state.base(self.segment),
                self.offset,
                &mut self.cursor,
            )
        }
    }

    /// Borrows the next record for the duration of `consume`. Returns `false`
    /// without calling it when no record is visible. If the callback unwinds,
    /// the reader stays on the same record.
    pub fn try_consume(&mut self, consume: impl FnOnce(&[u8])) -> bool {
        let mut frame = self.observe();
        if let Frame::Sealed = frame {
            let next = (self.segment + 1) & (S - 1);
            // The predecessor pin prevents a lap past this reader. Acquire the
            // successor pin before letting the writer observe zero predecessor pins.
            self.state.segments[next].pins.0.fetch_add(1, Relaxed);
            self.state.release_pin(self.segment);
            self.segment = next;
            self.offset = 0;
            self.cursor = Default::default();
            frame = self.observe();
        }
        let Frame::Ready(len) = frame else {
            return false;
        };
        let base = self.state.base(self.segment);
        // SAFETY: the acquired publication covers this complete, immutable frame.
        // The pin remains held for the entire callback, which cannot retain the
        // borrow. Only an exclusive borrow of this endpoint can transfer its pin.
        consume(unsafe { slice::from_raw_parts(base.add(self.offset + HEADER), len) });
        self.offset = P::next_offset(self.offset, len);
        P::consumed(&mut self.cursor, len);
        true
    }
}

impl<const B: usize, const S: usize, P: Publication> Drop for Reader<B, S, P> {
    fn drop(&mut self) {
        self.state.release_pin(self.segment);
        self.state.registrations.0.fetch_sub(1, Relaxed);
    }
}
