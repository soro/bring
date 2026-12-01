"""Single-writer broadcast rings for contiguous, variable-length byte records.

Call `create()` for a writer and a copyable subscription handle.
`subscriptions.try_subscribe()` returns an optional reader positioned at a
committed tail observed during registration. The writer copies a byte span
with `try_write(source)` or lends the payload to `try_write_with(size, fill)`.
Each subscriber borrows its next record with `try_consume(consume)`. The span
is valid through the callback. A slow subscriber can delay segment reuse until
it advances, is destroyed or calls `unsubscribe()`.
"""

from bring._pins import BroadcastEndpoints, SegmentPins
from std.atomic import Atomic, Ordering
from std.collections import ImmSpan, MutSpan, Span
from std.memory import Alignment, Allocation, ArcPointer, Layout, alloc, dealloc

comptime _ALIGNMENT = Alignment.of_bytes[64]()
comptime _HEADER = 4
comptime _BANKS = 8
comptime _SENTINEL = UInt32.MAX
# A nonnegative observation is a record length, including the empty record.
comptime _EMPTY = -1
comptime _SEALED = -2


struct _Position[inline_headers: Bool](Copyable):
    comptime Phase = NoneType if Self.inline_headers else UInt32
    var segment: Int
    var offset: Int
    var _phase: Self.Phase

    def __init__(out self, segment: Int):
        self.segment = segment
        self.offset = 0
        comptime if Self.inline_headers:
            self._phase = rebind[Self.Phase](None)
        else:
            self._phase = rebind[Self.Phase](UInt32(0))

    def bank(self) -> Int:
        return (Int(rebind[UInt32](self._phase)) // 8) & (_BANKS - 1)

    def advance_phase(mut self, size: Int):
        var weight = UInt32(4) if size >= 128 - _HEADER else UInt32(1)
        self._phase = rebind[Self.Phase](rebind[UInt32](self._phase) + weight)


struct _Storage[inline_headers: Bool, stride: Int, segments: Int](Movable):
    # Cache-line-aligned bank words share one allocation with the byte arena.
    # The inline variant has a zero-byte prefix and allocates only the arena.
    comptime metadata_bytes = 0 if Self.inline_headers else Self.segments * (
        _BANKS + 1
    ) * 64
    var pins: SegmentPins
    var _arena: Allocation[UInt8, alignment=_ALIGNMENT]

    def __init__(out self):
        self.pins = SegmentPins(Self.segments)
        self._arena = alloc(
            Layout[UInt8, alignment=_ALIGNMENT](
                count=Self.metadata_bytes + Self.stride * Self.segments
            )
        )
        # Writable spans contain initialized bytes even on the arena's first lap.
        # Zero also initializes all banks and each segment's first inline header.
        self._arena.unsafe_span().fill(0)
        comptime if not Self.inline_headers:
            for segment in range(Self.segments):
                self._store_bank[Ordering.RELAXED](segment, _BANKS, _SENTINEL)

    def __deinit__(deinit self):
        dealloc(self._arena^)

    def bytes(
        self, segment: Int, offset: Int
    ) -> type_of(self._arena.unsafe_ptr()):
        return self._arena.unsafe_ptr().unsafe_offset(
            Self.metadata_bytes + segment * Self.stride + offset
        )

    def _bank_word(
        self, segment: Int, bank: Int
    ) -> type_of(self._arena.unsafe_ptr().unsafe_bitcast[UInt32]()):
        var offset = (segment * (_BANKS + 1) + bank) * 64
        return (
            self._arena.unsafe_ptr()
            .unsafe_offset(offset)
            .unsafe_bitcast[UInt32]()
        )

    def _store_bank[
        order: Ordering
    ](self, segment: Int, bank: Int, end: UInt32):
        Atomic[UInt32].store[ordering=order](
            self._bank_word(segment, bank).unsafe_mut_cast[True](), end
        )

    def _load_bank(self, segment: Int, bank: Int) -> UInt32:
        return Atomic[UInt32].load[ordering=Ordering.ACQUIRE](
            self._bank_word(segment, bank)
        )

    @staticmethod
    def next_offset(offset: Int, size: Int) -> Int:
        comptime if Self.inline_headers:
            return offset + _HEADER + ((size + 3) & ~3)
        else:
            return offset + _HEADER + size

    @staticmethod
    def _store_header[
        order: Ordering
    ](address: Pointer[UInt8, _], value: UInt32):
        var word = address.unsafe_bitcast[UInt32]().unsafe_mut_cast[True]()
        Atomic[UInt32].store[ordering=order](word, value)

    def _packed_size(self, segment: Int, offset: Int) -> Int:
        var ptr = self.bytes(segment, offset).unsafe_bitcast[UInt32]()
        return Int(ptr.unsafe_load[alignment=1, invariant=False]())

    def reset(self, segment: Int):
        comptime if Self.inline_headers:
            Self._store_header[Ordering.RELAXED](self.bytes(segment, 0), 0)
        else:
            for bank in range(_BANKS):
                self._store_bank[Ordering.RELAXED](segment, bank, 0)
            self._store_bank[Ordering.RELAXED](segment, _BANKS, _SENTINEL)

    def seal(self, pos: _Position[Self.inline_headers]):
        comptime if Self.inline_headers:
            Self._store_header[Ordering.RELEASE](
                self.bytes(pos.segment, pos.offset), _SENTINEL
            )
        else:
            self._store_bank[Ordering.RELEASE](
                pos.segment, _BANKS, UInt32(pos.offset)
            )

    def publish(
        self,
        header: Pointer[UInt8, _],
        mut pos: _Position[Self.inline_headers],
        size: Int,
    ):
        var end = Self.next_offset(pos.offset, size)
        comptime if Self.inline_headers:
            # Clear the next header before releasing this one. Its storage can
            # still contain a previous lap's payload, even at exact fit.
            Self._store_header[Ordering.RELAXED](
                header.unsafe_offset(end - pos.offset), 0
            )
            Self._store_header[Ordering.RELEASE](header, UInt32(size) + 1)
        else:
            var ptr = header.unsafe_bitcast[UInt32]()
            ptr.unsafe_mut_cast[True]().unsafe_store[alignment=1](UInt32(size))
            self._store_bank[Ordering.RELEASE](
                pos.segment, pos.bank(), UInt32(end)
            )
            pos.advance_phase(size)
        pos.offset = end

    def observe(
        self, pos: _Position[Self.inline_headers], mut readable: Int
    ) -> Int:
        comptime if Self.inline_headers:
            var ptr = self.bytes(pos.segment, pos.offset).unsafe_bitcast[
                UInt32
            ]()
            var word = Atomic[UInt32].load[ordering=Ordering.ACQUIRE](ptr)
            if word == _SENTINEL:
                return _SEALED
            return Int(word) - 1
        else:
            if pos.offset == readable:
                var end = Int(self._load_bank(pos.segment, pos.bank()))
                if end > pos.offset:
                    readable = end
                else:
                    var seal = self._load_bank(pos.segment, _BANKS)
                    if seal == _SENTINEL:
                        return _EMPTY
                    if Int(seal) == pos.offset:
                        return _SEALED
                    readable = Int(seal)
            # The acquired end covers this packed header and the entire payload.
            return self._packed_size(pos.segment, pos.offset)

    def join(self, segment: Int) -> _Position[Self.inline_headers]:
        var pos = _Position[Self.inline_headers](segment)
        comptime if Self.inline_headers:
            var unused = 0
            while True:
                var size = self.observe(pos, unused)
                if size < 0:
                    break
                pos.offset = Self.next_offset(pos.offset, size)
        else:
            # Each acquired end covers an immutable prefix. Parsing the longest
            # one restores the bank phase at the observed registration tail.
            var end = 0
            for bank in range(_BANKS):
                end = max(end, Int(self._load_bank(segment, bank)))
            while pos.offset < end:
                var size = self._packed_size(segment, pos.offset)
                pos.offset = Self.next_offset(pos.offset, size)
                pos.advance_phase(size)
        return pos^


struct _Geometry[capacity: Int, segments: Int, inline_headers: Bool]:
    comptime segment_size = Self.capacity // Self.segments
    comptime max_record_size = Self.segment_size - _HEADER
    # Include space for the exact-fit frontier and align each inline segment.
    comptime stride = (
        (
            (((Self.segment_size + 3) & ~3) + _HEADER + 63) & ~63
        ) if Self.inline_headers else Self.segment_size
    )
    comptime Storage = _Storage[Self.inline_headers, Self.stride, Self.segments]


@align(64)
@fieldwise_init
struct _Writer[capacity: Int, segments: Int, inline_headers: Bool](Movable):
    comptime Geometry = _Geometry[
        Self.capacity, Self.segments, Self.inline_headers
    ]
    var _state: ArcPointer[Self.Geometry.Storage]
    var _pos: _Position[Self.inline_headers]

    @staticmethod
    def _advance(
        state: Self.Geometry.Storage, mut pos: _Position[Self.inline_headers]
    ) -> Bool:
        var next = (pos.segment + 1) & (Self.segments - 1)
        if not state.pins.reusable(next):
            return False
        state.pins.close(pos.segment)
        state.reset(next)
        state.pins.open(next)
        # A reader acquiring the predecessor's seal can now enter its successor.
        state.seal(pos)
        pos = _Position[Self.inline_headers](next)
        return True

    def try_write_with[
        F: def[o: MutOrigin](MutSpan[UInt8, o])
    ](mut self, size: Int, fill: F) -> Bool:
        """Fill a contiguous unpublished record. Failure skips the callback."""
        if size < 0 or size > Self.Geometry.max_record_size:
            return False
        if self._pos.offset > Self.Geometry.max_record_size - size:
            if not Self._advance(self._state[], self._pos):
                return False
        var header = self._state[].bytes(self._pos.segment, self._pos.offset)
        var loan = 0
        var ptr = header.unsafe_mut_cast[True]().unsafe_origin_cast[
            origin_of(loan)
        ]()
        fill(Span(unsafe_ptr=ptr.unsafe_offset(_HEADER), length=size))
        self._state[].publish(header, self._pos, size)
        return True

    def try_write(mut self, source: ImmSpan[UInt8, _]) -> Bool:
        """Copy one initialized byte span as a record."""

        def copy(outgoing: MutSpan[UInt8, _]) {imm}:
            outgoing.copy_from(source)

        return self.try_write_with(len(source), copy)


@align(64)
@fieldwise_init
struct _Reader[capacity: Int, segments: Int, inline_headers: Bool](Movable):
    comptime Geometry = _Geometry[
        Self.capacity, Self.segments, Self.inline_headers
    ]
    var _state: ArcPointer[Self.Geometry.Storage]
    var _pos: _Position[Self.inline_headers]
    var _readable: Int

    def __deinit__(deinit self):
        self._state[].pins.leave(self._pos.segment)

    def unsubscribe(deinit self):
        """Consume this reader and release its segment pin immediately."""
        self^.__deinit__()

    def try_consume[
        F: def[o: ImmOrigin](ImmSpan[UInt8, o])
    ](mut self, consume: F) -> Bool:
        """Borrow one shared immutable payload while this reader pins its segment.
        """
        var size = self._state[].observe(self._pos, self._readable)
        if size == _SEALED:
            var next = (self._pos.segment + 1) & (Self.segments - 1)
            self._state[].pins.transfer(self._pos.segment, next)
            self._pos = _Position[Self.inline_headers](next)
            comptime if not Self.inline_headers:
                self._readable = 0
            size = self._state[].observe(self._pos, self._readable)
        if size < 0:
            return False
        var payload = self._state[].bytes(
            self._pos.segment, self._pos.offset + _HEADER
        )
        var loan = 0
        var ptr = payload.unsafe_origin_cast[origin_of(loan)]().as_imm()
        consume(Span(unsafe_ptr=ptr, length=size))
        self._pos.offset = Self.Geometry.Storage.next_offset(
            self._pos.offset, size
        )
        comptime if not Self.inline_headers:
            self._pos.advance_phase(size)
        return True


@fieldwise_init
struct _Subscriptions[capacity: Int, segments: Int, inline_headers: Bool](
    Copyable
):
    comptime Geometry = _Geometry[
        Self.capacity, Self.segments, Self.inline_headers
    ]
    comptime Reader = _Reader[Self.capacity, Self.segments, Self.inline_headers]
    var _state: ArcPointer[Self.Geometry.Storage]

    def try_subscribe(self) -> Optional[Self.Reader]:
        """Join at a tail observed during this call. A racing handoff may require retry.
        """
        var segment = self._state[].pins.try_join()
        if segment < 0:
            return None
        var pos = self._state[].join(segment)
        var offset = pos.offset
        return Self.Reader(self._state.copy(), pos^, offset)


struct _Ring[capacity: Int, segments: Int, inline_headers: Bool]:
    comptime Geometry = _Geometry[
        Self.capacity, Self.segments, Self.inline_headers
    ]
    comptime max_record_size = Self.Geometry.max_record_size
    comptime Writer = _Writer[Self.capacity, Self.segments, Self.inline_headers]
    comptime Reader = _Reader[Self.capacity, Self.segments, Self.inline_headers]
    comptime Subscriptions = _Subscriptions[
        Self.capacity, Self.segments, Self.inline_headers
    ]

    @staticmethod
    def create() -> BroadcastEndpoints[Self.Writer, Self.Subscriptions]:
        comptime assert (
            Self.segments >= 2 and (Self.segments & (Self.segments - 1)) == 0
        )
        comptime assert Self.capacity % Self.segments == 0
        comptime assert Self.Geometry.segment_size >= _HEADER and UInt(
            Self.Geometry.segment_size
        ) < UInt(_SENTINEL)
        comptime assert Self.segments <= Int.MAX // Self.Geometry.stride
        comptime assert Self.segments < Int.MAX // 64
        comptime if not Self.inline_headers:
            comptime assert (
                Self.Geometry.stride
                <= Int.MAX // Self.segments - 64 * (_BANKS + 1)
            )
        var state = ArcPointer(Self.Geometry.Storage())
        return BroadcastEndpoints(
            Self.Writer(state.copy(), _Position[Self.inline_headers](0)),
            Self.Subscriptions(state^),
        )


comptime SizeWeightedSpmcByteRing[capacity: Int, segments: Int] = _Ring[
    capacity, segments, False
]
"""Broadcast packed records through eight publication banks per segment.

Larger records advance the bank rotation faster. One acquired bank position
can cover several records. The largest payload is `capacity // segments - 4`.

Parameters:
    capacity: Total bytes for records and their headers, divisible by segments.
    segments: Number of equal-sized segments, a power of two of at least two.
"""


comptime SpmcBroadcastByteRing[capacity: Int, segments: Int] = _Ring[
    capacity, segments, True
]
"""Broadcast each record by publishing its aligned length word in place.

Headers start on four-byte boundaries. The largest payload is
`capacity // segments - 4`.

Parameters:
    capacity: Logical record storage in bytes, divisible by segments.
    segments: Number of equal-sized segments, a power of two of at least two.
"""


comptime InlineHeaderSpmcByteRing = SpmcBroadcastByteRing
"""Explicit name for the inline-header policy used by `SpmcBroadcastByteRing`."""
