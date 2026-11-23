"""Bounded fixed-size queues for one producer and one consumer."""

from std.collections import ImmSpan, Span
from std.memory import ArcPointer, unsafe_destroy_n, unsafe_uninit_copy_n
from std.sys import size_of
from std.traits import IsTriviallyCopyable, IsTriviallyDeinitable

from bring._endpoints import SpscEndpoints
from ._storage import (
    WriteBatch as SpscBatch,
    _Publication,
    _Storage,
    _fill_slot,
    _inspect_slot,
)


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

    def _contiguous_count(self, maximum: Int, index: Int) -> Int:
        var count = min(maximum, Int(self._limit - self._pos))
        return min(count, Self.capacity - index)

    def _publish(mut self, start: UInt64, count: Int):
        self._pos = start + UInt64(count)
        Self._publication.publish(self._owner.ptr()[], start, self._pos, count)

    def try_emplace(mut self, make: Some[def() -> Self.T]) -> Bool:
        """Invoke the factory when a slot is available, then publish its value."""
        if not self._prepare():
            return False
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        var slot = self._owner.ptr()[].exclusive_slot(index)
        slot.unsafe_write(init_with=make)
        self._publish(self._pos, 1)
        return True

    def try_fill_slot(
        mut self, fill: Some[def(mut Self.T)]
    ) -> Bool where conforms_to(Self.T, Defaultable):
        """Lend the default-initialized slot to fill, then publish it."""
        if not self._prepare():
            return False
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        _fill_slot(self._owner.ptr()[].exclusive_slot(index), fill)
        self._publish(self._pos, 1)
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
        var length = self._contiguous_count(maximum, index)
        var base = self._owner.ptr()[].exclusive_slot(index)
        var batch = SpscBatch[Self.T, type_of(base).origin](
            unsafe_base=base, length=length
        )
        fill(batch)
        var count = batch._filled
        if count:
            self._publish(start, count)
        return count

    def write_batch(mut self, values: ImmSpan[Self.T, _]) -> Int:
        """Copy the contiguous prefix that fits and return the number published."""
        if len(values) == 0 or not self._prepare():
            return 0
        var start = self._pos
        var index = Int(start & UInt64(Self.capacity - 1))
        var count = self._contiguous_count(len(values), index)
        # Even a source borrowed from our reader stays outside the writable range.
        unsafe_uninit_copy_n[overlapping=False](
            dest=self._owner.ptr()[].exclusive_slot(index),
            src=values.unsafe_ptr(),
            count=count,
        )
        self._publish(start, count)
        return count


@fieldwise_init
struct _ReadWindow(Movable):
    var limit: UInt64
    var published: UInt64
    var segment_end: UInt64

    def update_limit(mut self, pos: UInt64):
        self.limit = pos + min(self.published - pos, self.segment_end - pos)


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
        var size = UInt64(Self._segment_size)
        self._window = _ReadWindow(start, start, (start & ~(size - 1)) + size)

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
        window.update_limit(pos)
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
        def visit[o: ImmOrigin](ref[o] value: Self.T) {imm consume}:
            consume(value)

        return self.try_consume_ref(visit)

    def try_consume_ref[F: def[o: ImmOrigin](ref[o] Self.T)](
        mut self, inspect: F
    ) -> Bool:
        """Lend an immutable reference to the slot until inspect returns."""
        if self._pos == self._window.limit and not Self._refresh(
            self._owner.ptr()[], self._pos, self._window
        ):
            return False
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        var slot = self._owner.ptr()[].exclusive_slot(index)
        _inspect_slot(slot.as_imm(), inspect)
        slot.unsafe_deinit_pointee()
        self._pos += 1
        return True

    def consume_batch[
        F: def[o: ImmOrigin](ImmSpan[Self.T, o])
    ](mut self, maximum: Int, consume: F) -> Int:
        """Lend a contiguous published prefix and release completed segments on return."""
        if maximum <= 0:
            return 0
        var start = self._pos
        var state = self._owner.ptr()
        if start == self._window.limit and not Self._refresh(
            state[], start, self._window
        ):
            return 0
        var index = Int(start & UInt64(Self.capacity - 1))
        var count = min(
            maximum, Int(self._window.published - start), Self.capacity - index
        )
        var base = state[].exclusive_slot(index)
        # The callback's origin expires before these slots can be released.
        var loan = 0
        consume(
            Span(
                unsafe_ptr=base.unsafe_origin_cast[origin_of(loan)]().as_imm(),
                length=count,
            )
        )
        unsafe_destroy_n(base, count)
        self._pos = start + UInt64(count)
        if UInt64(count) >= self._window.segment_end - start:
            # A single release covers every segment completed by this borrow.
            var size = UInt64(Self._segment_size)
            var completed = self._pos & ~(size - 1)
            state[].store(Self._publication.lines, completed)
            self._window.segment_end = completed + size
            self._window.update_limit(self._pos)
        return count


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
