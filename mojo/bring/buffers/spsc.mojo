"""One writer and one reader exchanging contiguous, variable-length records.

Call `create()` to obtain a writer and a reader. Use `try_write(source)` to
copy a byte span or `try_write_with(size, fill)` to fill the payload in place.
The reader borrows one immutable record with `try_consume(consume)`.
Both endpoints return `False` when the operation cannot complete and skip
the callback. Empty records are valid. A payload of up to `max_record_size`
bytes fits alongside its four-byte header in one segment.
"""

from bring._endpoints import SpscEndpoints
from std.atomic import Atomic, Ordering
from std.collections import ImmSpan, MutSpan, Span
from std.memory import Alignment, Allocation, ArcPointer, Layout, alloc, dealloc

comptime _ALIGNMENT = Alignment.of_bytes[64]()
comptime _HEADER = 4
comptime _OPEN = UInt32.MAX


@align(64)
@fieldwise_init
struct _Line[T: TrivialRegisterPassable](Copyable):
    var value: Self.T


struct _Storage(Movable):
    var _payload: Allocation[UInt8, alignment=_ALIGNMENT]
    var _ends: Allocation[_Line[UInt32]]
    var _reader_segment: Allocation[_Line[UInt]]

    def __init__(out self, capacity: Int, segments: Int, banks: Int):
        self._payload = alloc(
            Layout[UInt8, alignment=_ALIGNMENT](count=capacity)
        )
        self._ends = alloc(Layout[_Line[UInt32]](count=segments * (banks + 1)))
        self._reader_segment = alloc(Layout[_Line[UInt]].single())

        # A fill callback can read every byte in the span it receives, even on
        # the first lap. Subsequent laps retain their old bytes.
        self._payload.unsafe_span().fill(0)
        for segment in range(segments):
            for bank in range(banks + 1):
                var i = segment * (banks + 1) + bank
                var initial = _OPEN if bank == banks else UInt32(0)
                self._ends.unsafe_ptr().unsafe_offset(i).unsafe_write(
                    _Line[UInt32](initial)
                )
        self._reader_segment.unsafe_ptr().unsafe_write(_Line[UInt](0))

    def __deinit__(deinit self):
        dealloc(self._reader_segment^)
        dealloc(self._ends^)
        dealloc(self._payload^)

    def release_segment(self, next: UInt):
        Atomic[UInt].store[ordering=Ordering.RELEASE](
            Pointer(
                to=self._reader_segment.unsafe_ptr()[].value
            ).unsafe_mut_cast[True](),
            next,
        )

    def acquired_segment(self) -> UInt:
        return Atomic[UInt].load[ordering=Ordering.ACQUIRE](
            Pointer(to=self._reader_segment.unsafe_ptr()[].value)
        )


@fieldwise_init
struct _Bases(ImplicitlyCopyable):
    # Both pointees are in fixed-size allocations kept alive by the endpoint.
    var payload: Pointer[UInt8, ImmUntrackedOrigin]
    var metadata: Pointer[_Line[UInt32], ImmUntrackedOrigin]

    @staticmethod
    def for_segment[
        segment_size: Int, segments: Int, banks: Int
    ](state: _Storage, sequence: UInt) -> Self:
        var physical = Int(sequence & UInt(segments - 1))
        return Self(
            state._payload.unsafe_ptr()
            .unsafe_offset(physical * segment_size)
            .unsafe_origin_cast[ImmUntrackedOrigin](),
            state._ends.unsafe_ptr()
            .unsafe_offset(physical * (banks + 1))
            .unsafe_origin_cast[ImmUntrackedOrigin](),
        )

    def load_end(self, bank: Int) -> UInt32:
        return Atomic[UInt32].load[ordering=Ordering.ACQUIRE](
            Pointer(to=self.metadata.unsafe_offset(bank)[].value)
        )

    def store_end[order: Ordering](self, bank: Int, value: UInt32):
        # Only the writer updates ends. All accesses after creation are atomic.
        Atomic[UInt32].store[ordering=order](
            Pointer(
                to=self.metadata.unsafe_offset(bank)[].value
            ).unsafe_mut_cast[True](),
            value,
        )


struct _Position[segment_size: Int, segments: Int, banks: Int, cached: Bool](
    Copyable
):
    comptime _Cache = _Bases if Self.cached else NoneType
    var segment: UInt
    var offset: UInt32
    var ordinal: UInt32
    var _cache: Self._Cache

    def __init__(out self, state: _Storage, segment: UInt):
        self.segment = segment
        self.offset = 0
        self.ordinal = 0
        comptime if Self.cached:
            self._cache = rebind[Self._Cache](
                _Bases.for_segment[
                    Self.segment_size, Self.segments, Self.banks
                ](state, segment)
            )
        else:
            self._cache = rebind[Self._Cache](None)

    def bases(self, state: _Storage) -> _Bases:
        comptime if Self.cached:
            return rebind[_Bases](self._cache)
        else:
            return _Bases.for_segment[
                Self.segment_size, Self.segments, Self.banks
            ](state, self.segment)

    def bank[group: Int](self) -> Int:
        return (Int(self.ordinal) // group) & (Self.banks - 1)

    def finish(mut self, end: UInt32):
        self.offset = end
        comptime if Self.banks > 1:
            self.ordinal += 1


@align(64)
@fieldwise_init
struct _Writer[
    capacity: Int, segments: Int, group: Int, banks: Int, cached: Bool
](Movable):
    var _state: ArcPointer[_Storage]
    comptime _Pos = _Position[
        Self.capacity // Self.segments, Self.segments, Self.banks, Self.cached
    ]
    var _pos: Self._Pos
    var _segment_limit: UInt

    @staticmethod
    def _advance(
        state: _Storage, mut pos: Self._Pos, mut segment_limit: UInt
    ) -> Bool:
        var next = pos.segment + 1
        if next == segment_limit:
            segment_limit = state.acquired_segment() + UInt(Self.segments)
            if next == segment_limit:
                return False

        var next_pos = Self._Pos(state, next)
        var successor = next_pos.bases(state)
        for i in range(Self.banks):
            successor.store_end[Ordering.RELAXED](i, 0)
        successor.store_end[Ordering.RELAXED](Self.banks, _OPEN)
        var old = pos.bases(state)
        # Acquiring this seal gives the reader the successor's freshly reset banks.
        old.store_end[Ordering.RELEASE](Self.banks, pos.offset)
        pos = next_pos^
        return True

    def try_write_with[
        F: def[o: MutOrigin](MutSpan[UInt8, o])
    ](mut self, size: Int, fill: F) -> Bool:
        """Fill the unpublished payload once, then publish it. Zero length is valid.
        """
        comptime segment_size = Self.capacity // Self.segments
        if size < 0 or size > segment_size - _HEADER:
            return False
        var footprint = size + _HEADER
        if footprint > segment_size - Int(self._pos.offset):
            if not Self._advance(self._state[], self._pos, self._segment_limit):
                return False

        var bases = self._pos.bases(self._state[])
        var header = bases.payload.unsafe_offset(Int(self._pos.offset))
        # This writer exclusively owns the unpublished range. Give the callback
        # a fresh local origin; it cannot retain the span for a later lap.
        var loan = 0
        var ptr = header.unsafe_mut_cast[True]().unsafe_origin_cast[
            origin_of(loan)
        ]()
        ptr.unsafe_bitcast[UInt32]().unsafe_store[alignment=1](UInt32(size))
        fill(Span(unsafe_ptr=ptr.unsafe_offset(_HEADER), length=size))

        var bank = self._pos.bank[Self.group]()
        var end = self._pos.offset + UInt32(footprint)
        self._pos.finish(end)
        bases.store_end[Ordering.RELEASE](bank, end)
        return True

    def try_write(mut self, source: ImmSpan[UInt8, _]) -> Bool:
        """Copy one record from initialized bytes."""

        def copy(outgoing: MutSpan[UInt8, _]) {imm}:
            outgoing.copy_from(source)

        return self.try_write_with(len(source), copy)


@align(64)
@fieldwise_init
struct _Reader[
    capacity: Int, segments: Int, group: Int, banks: Int, cached: Bool
](Movable):
    var _state: ArcPointer[_Storage]
    comptime _Pos = _Position[
        Self.capacity // Self.segments, Self.segments, Self.banks, Self.cached
    ]
    var _pos: Self._Pos
    var _readable: UInt32

    def _refresh(mut self) -> Bool:
        var bases = self._pos.bases(self._state[])
        var end = bases.load_end(self._pos.bank[Self.group]())
        if end > self._pos.offset:
            self._readable = end
            return True
        var seal = bases.load_end(Self.banks)
        if seal == _OPEN:
            return False
        if self._pos.offset < seal:
            self._readable = seal
            return True

        var next = self._pos.segment + 1
        self._state[].release_segment(next)
        self._pos = Self._Pos(self._state[], next)
        bases = self._pos.bases(self._state[])
        seal = bases.load_end(Self.banks)
        self._readable = bases.load_end(0) if seal == _OPEN else seal
        return self._readable != 0

    def try_consume[
        F: def[o: ImmOrigin](ImmSpan[UInt8, o])
    ](mut self, consume: F) -> Bool:
        """Lend one published payload through the callback, then advance."""
        if self._pos.offset == self._readable and not self._refresh():
            return False
        var header = self._pos.bases(self._state[]).payload.unsafe_offset(
            Int(self._pos.offset)
        )
        var size = header.unsafe_bitcast[UInt32]().unsafe_load[
            alignment=1, invariant=False
        ]()
        # The acquired end covers this complete record. Only a later consume
        # call may release this segment to the writer.
        var loan = 0
        var ptr = header.unsafe_origin_cast[origin_of(loan)]().as_imm()
        consume(Span(unsafe_ptr=ptr.unsafe_offset(_HEADER), length=Int(size)))
        self._pos.finish(self._pos.offset + UInt32(_HEADER) + size)
        return True


struct _RecordBankedSpscByteRing[
    capacity: Int,
    segments: Int,
    records_per_bank: Int,
    banks: Int,
    cached: Bool,
]:
    """Geometry for a bounded record ring with cache-line-isolated publication banks.
    """

    comptime max_record_size = Self.capacity // Self.segments - _HEADER
    comptime Writer = _Writer[
        Self.capacity,
        Self.segments,
        Self.records_per_bank,
        Self.banks,
        Self.cached,
    ]
    comptime Reader = _Reader[
        Self.capacity,
        Self.segments,
        Self.records_per_bank,
        Self.banks,
        Self.cached,
    ]

    @staticmethod
    def create() -> SpscEndpoints[Self.Writer, Self.Reader]:
        comptime assert (
            Self.segments >= 2 and (Self.segments & (Self.segments - 1)) == 0
        )
        comptime assert Self.segments <= Self.capacity // _HEADER
        comptime assert Self.capacity % Self.segments == 0
        comptime assert UInt(Self.capacity // Self.segments) < UInt(_OPEN)
        comptime assert (
            Self.records_per_bank > 0
            and (Self.records_per_bank & (Self.records_per_bank - 1)) == 0
        )
        comptime assert Self.banks > 0 and (Self.banks & (Self.banks - 1)) == 0
        comptime assert Self.banks < Int.MAX // 64 // Self.segments
        var state = ArcPointer(
            _Storage(Self.capacity, Self.segments, Self.banks)
        )
        var pos = Self.Writer._Pos(state[], 0)
        return SpscEndpoints(
            Self.Writer(state.copy(), pos.copy(), UInt(Self.segments)),
            Self.Reader(state^, pos^, 0),
        )


comptime RecordBankedSpscByteRing[
    capacity: Int, segments: Int, records_per_bank: Int = 8, banks: Int = 8
] = _RecordBankedSpscByteRing[
    capacity, segments, records_per_bank, banks, False
]
"""A packed SPSC byte ring that computes segment addresses from its position.

Parameters:
    capacity: Total bytes for records and their headers, divisible by segments.
    segments: Number of equal-sized segments, a power of two of at least two.
    records_per_bank: Records published to one bank before moving to the next.
        Must be a positive power of two.
    banks: Number of publication banks per segment, a positive power of two.
"""


comptime SpscByteRing[
    capacity: Int, segments: Int, records_per_bank: Int = 8, banks: Int = 8
] = _RecordBankedSpscByteRing[capacity, segments, records_per_bank, banks, True]
"""A packed SPSC byte ring whose endpoints cache the current segment addresses.

Parameters:
    capacity: Total bytes for records and their headers, divisible by segments.
    segments: Number of equal-sized segments, a power of two of at least two.
    records_per_bank: Records published to one bank before moving to the next.
        Must be a positive power of two.
    banks: Number of publication banks per segment, a positive power of two.
"""


comptime CachedRecordBankedSpscByteRing = SpscByteRing
"""Explicit name for the cached record-banked policy used by `SpscByteRing`."""
