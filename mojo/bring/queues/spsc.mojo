"""Bounded fixed-size queues for one producer and one consumer."""

from std.memory import ArcPointer
from std.sys import size_of
from std.traits import IsTriviallyCopyable, IsTriviallyDeinitable

from bring._endpoints import SpscEndpoints
from ._storage import WriteBatch as SpscBatch, _Publication, _Storage


@align(64)
struct SpscWriter[
    T: Copyable & Deinitable, capacity: Int, block: Int, two_tier: Bool = False
](Movable):
    comptime _publication = _Publication[
        Self.capacity, Self.block, Self.two_tier
    ]
    var _owner: ArcPointer[_Storage[Self.T]]
    var _pos: UInt64
    var _limit: UInt64

    def __init__(
        out self, var owner: ArcPointer[_Storage[Self.T]], start: UInt64
    ):
        self._owner = owner^
        self._pos = start
        self._limit = start + UInt64(Self.capacity)

    def _prepare(mut self) -> Bool:
        if self._pos == self._limit:
            # The acquire returns storage only after its last read.
            self._limit = self._owner.ptr()[].load(
                Self._publication.lines
            ) + UInt64(Self.capacity)
        return self._pos != self._limit

    def _publish_one(mut self):
        var start = self._pos
        self._pos += 1
        Self._publication.publish(self._owner.ptr()[], start, self._pos, 1)

    def try_emplace(mut self, make: Some[def() -> Self.T]) -> Bool:
        """Invoke the factory at the reusable slot, then publish the result."""
        if not self._prepare():
            return False
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        var slot = self._owner.ptr()[].exclusive_slot(index)
        slot.unsafe_write(init_with=make)
        self._publish_one()
        return True

    def try_push(mut self, value: Self.T) -> Bool:
        return self.try_emplace(lambda () -> Self.T: value.copy())

    def produce_up_to(
        mut self,
        maximum: Int,
        fill: Some[def[o: MutOrigin](mut SpscBatch[Self.T, o])],
    ) -> Int:
        """Offer one contiguous span and publish only its initialized prefix."""
        if maximum <= 0 or not self._prepare():
            return 0
        var start = self._pos
        var index = Int(start & UInt64(Self.capacity - 1))
        var length = min(
            maximum, Int(self._limit - start), Self.capacity - index
        )
        var base = self._owner.ptr()[].exclusive_slot(index)
        var batch = SpscBatch[Self.T, type_of(base).origin](
            unsafe_base=base, length=length
        )
        fill(batch)
        var count = batch._filled
        if count:
            self._pos = start + UInt64(count)
            Self._publication.publish(
                self._owner.ptr()[], start, self._pos, count
            )
        return count


@fieldwise_init
struct _ReadWindow(Movable):
    var limit: UInt64
    var published: UInt64
    var segment_end: UInt64


@align(64)
struct SpscReader[
    T: Copyable & Deinitable,
    capacity: Int,
    segments: Int,
    block: Int,
    two_tier: Bool = False,
](Movable):
    comptime _publication = _Publication[
        Self.capacity, Self.block, Self.two_tier
    ]
    comptime _segment_size = Self.capacity // Self.segments
    var _owner: ArcPointer[_Storage[Self.T]]
    var _pos: UInt64
    var _window: _ReadWindow

    def __init__(
        out self, var owner: ArcPointer[_Storage[Self.T]], start: UInt64
    ):
        self._owner = owner^
        self._pos = start
        self._window = _ReadWindow(
            start, start, start + UInt64(Self._segment_size)
        )

    @staticmethod
    def _release(state: _Storage[Self.T], pos: UInt64, mut segment_end: UInt64):
        if pos == segment_end:
            state.store(Self._publication.lines, pos)
            segment_end += UInt64(Self._segment_size)

    def release(mut self):
        Self._release(self._owner.ptr()[], self._pos, self._window.segment_end)

    @staticmethod
    def _refresh(
        state: _Storage[Self.T],
        pos: UInt64,
        mut window: _ReadWindow,
    ) -> Bool:
        Self._release(state, pos, window.segment_end)
        if pos == window.published:
            var observed = Self._publication.sample(state, pos)
            if observed - pos - 1 >= UInt64(Self.capacity):
                return False
            window.published = observed
        window.limit = pos + min(
            window.published - pos, window.segment_end - pos
        )
        return True

    def try_pop(mut self) -> Optional[Self.T]:
        if self._pos == self._window.limit and not Self._refresh(
            self._owner.ptr()[], self._pos, self._window
        ):
            return None
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        var slot = self._owner.ptr()[].exclusive_slot(index)
        var value = slot.unsafe_take_pointee()
        self._pos += 1
        return {value^}

    def try_consume(mut self, consume: Some[def(Self.T)]) -> Bool:
        if self._pos == self._window.limit and not Self._refresh(
            self._owner.ptr()[], self._pos, self._window
        ):
            return False
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        var slot = self._owner.ptr()[].exclusive_slot(index)
        consume(slot.as_imm()[])
        slot.unsafe_deinit_pointee()
        self._pos += 1
        return True


struct _SpscQueue[
    T: Copyable & Deinitable,
    capacity: Int,
    segments: Int,
    block: Int,
    two_tier: Bool,
]:
    """Queue for self-contained, trivially copyable payloads.

    Moving an endpoint transfers its role. An element that contains a pointer
    still requires its caller to guarantee the pointee's lifetime and safe
    cross-thread access.
    """

    comptime Writer = SpscWriter[
        Self.T, Self.capacity, Self.block, Self.two_tier
    ]
    comptime Reader = SpscReader[
        Self.T, Self.capacity, Self.segments, Self.block, Self.two_tier
    ]

    @staticmethod
    def create() -> SpscEndpoints[Self.Writer, Self.Reader]:
        return Self._create_at(0)

    @staticmethod
    def _create_at(start: UInt64) -> SpscEndpoints[Self.Writer, Self.Reader]:
        comptime assert (
            IsTriviallyCopyable[Self.T] and IsTriviallyDeinitable[Self.T]
        )
        comptime assert Self.capacity <= Int.MAX // max(1, size_of[Self.T]())
        comptime assert (
            Self.capacity >= 2 and (Self.capacity & (Self.capacity - 1)) == 0
        )
        comptime assert (
            Self.segments >= 2
            and Self.segments <= Self.capacity
            and (Self.segments & (Self.segments - 1)) == 0
        )
        comptime assert (
            Self.block > 0
            and Self.block <= Self.capacity // Self.segments
            and (Self.block & (Self.block - 1)) == 0
        )
        var owner = ArcPointer(
            _Storage[Self.T](
                Self.capacity,
                _Publication[Self.capacity, Self.block, Self.two_tier].lines
                + 1,
                start,
            )
        )
        return SpscEndpoints(
            Self.Writer(owner.copy(), start), Self.Reader(owner^, start)
        )


comptime BankedSpscQueue[
    T: Copyable & Deinitable,
    capacity: Int,
    segments: Int = min(capacity, 4),
    block: Int = min(64, capacity // segments),
] = _SpscQueue[T, capacity, segments, block, False]


comptime TwoTierSpscQueue[
    T: Copyable & Deinitable,
    capacity: Int,
    segments: Int = min(capacity, 4),
    block: Int = min(64, capacity // segments),
] = _SpscQueue[T, capacity, segments, block, True]
