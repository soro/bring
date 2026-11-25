"""A lossless fixed-size broadcast queue with a single writer and dynamic readers."""

from std.collections import ImmSpan, Span
from std.memory import ArcPointer, unsafe_destroy_n, unsafe_uninit_copy_n
from std.sys import size_of
from std.traits import IsTriviallyCopyable, IsTriviallyDeinitable

from bring._pins import BroadcastEndpoints, SegmentPins
from bring.queues._storage import (
    WriteBatch,
    _Publication,
    _Storage,
    _fill_slot,
    _inspect_slot,
)


struct _State[T: Copyable & Deinitable](Movable):
    var data: _Storage[Self.T]
    var pins: SegmentPins

    def __init__(out self, capacity: Int, segments: Int, start: UInt64):
        # Line 0 is the exact tail. Line 1 publishes completed blocks.
        self.data = _Storage[Self.T](capacity, 2, start)
        self.pins = SegmentPins(segments, start)


struct _Geometry[capacity: Int, segments: Int]:
    comptime size = UInt64(Self.capacity // Self.segments)

    @staticmethod
    def index(pos: UInt64) -> Int:
        return Int((pos // Self.size) & UInt64(Self.segments - 1))


@align(64)
struct _Writer[
    T: Copyable & Deinitable, capacity: Int, segments: Int, block: Int
](Movable):
    comptime _Segment = _Geometry[Self.capacity, Self.segments]
    comptime _Publication = _Publication[Self.capacity, Self.block, True]
    var _state: ArcPointer[_State[Self.T]]
    var _pos: UInt64
    var _segment_end: UInt64

    def __init__(
        out self, var state: ArcPointer[_State[Self.T]], start: UInt64
    ):
        self._state = state^
        self._pos = start
        self._segment_end = start + Self._Segment.size

    def _prepare(mut self) -> Bool:
        if self._pos == self._segment_end:
            var state = self._state.ptr()
            var dest = Self._Segment.index(self._pos)
            if not state[].pins.reusable(dest):
                return False
            var prev = (dest - 1) & (Self.segments - 1)
            state[].pins.close(prev)
            # Only segment zero starts open. Every previously opened segment
            # has its own physical index in its saved logical start. Reuse
            # retires a full segment of values left live by broadcast readers.
            if Self._Segment.index(state[].pins.begin(dest)) == dest:
                var index = Int(self._pos & UInt64(Self.capacity - 1))
                unsafe_destroy_n(
                    state[].data.exclusive_slot(index), Int(Self._Segment.size)
                )
            state[].pins.open_at(dest, self._pos)
            self._segment_end += Self._Segment.size
        return True

    def _publish(mut self, count: Int):
        var start = self._pos
        self._pos += UInt64(count)
        Self._Publication.publish(
            self._state.ptr()[].data, start, self._pos, count
        )

    def try_emplace(mut self, make: Some[def() -> Self.T]) -> Bool:
        """Invoke the factory when a slot is available, then publish its value."""
        if not self._prepare():
            return False
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        self._state.ptr()[].data.exclusive_slot(index).unsafe_write(
            init_with=make
        )
        self._publish(1)
        return True

    def try_fill_slot(
        mut self, fill: Some[def(mut Self.T)]
    ) -> Bool where conforms_to(Self.T, Defaultable):
        """Lend the default-initialized slot to fill, then publish to readers."""
        if not self._prepare():
            return False
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        _fill_slot(self._state.ptr()[].data.exclusive_slot(index), fill)
        self._publish(1)
        return True

    def try_push(mut self, value: Self.T) -> Bool:
        return self.try_emplace(lambda () -> Self.T: value.copy())

    def produce_up_to(
        mut self,
        maximum: Int,
        fill: Some[def[o: MutOrigin](mut WriteBatch[Self.T, o])],
    ) -> Int:
        """Offer at most one segment and publish its initialized prefix."""
        if maximum <= 0 or not self._prepare():
            return 0
        var count = min(maximum, Int(self._segment_end - self._pos))
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        var base = self._state.ptr()[].data.exclusive_slot(index)
        var batch = WriteBatch[Self.T, type_of(base).origin](
            unsafe_base=base, length=count
        )
        fill(batch)
        var filled = batch._filled
        if filled:
            self._publish(filled)
        return filled

    def write_batch(mut self, values: ImmSpan[Self.T, _]) -> Int:
        """Copy a contiguous prefix of values into the current segment."""
        if len(values) == 0 or not self._prepare():
            return 0
        var count = min(len(values), Int(self._segment_end - self._pos))
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        var base = self._state.ptr()[].data.exclusive_slot(index)
        # The unpublished destination is disjoint even from a pinned source
        # borrowed through this same queue's reader.
        unsafe_uninit_copy_n[overlapping=False](
            dest=base, src=values.unsafe_ptr(), count=count
        )
        self._publish(count)
        return count


@align(64)
struct _Reader[
    T: Copyable & Deinitable, capacity: Int, segments: Int, block: Int
](Movable):
    comptime _Segment = _Geometry[Self.capacity, Self.segments]
    comptime _Publication = _Publication[Self.capacity, Self.block, True]
    var _state: ArcPointer[_State[Self.T]]
    var _pos: UInt64
    var _limit: UInt64
    var _published: UInt64
    var _segment_end: UInt64

    def __init__(
        out self,
        var state: ArcPointer[_State[Self.T]],
        pos: UInt64,
        segment_end: UInt64,
    ):
        self._state = state^
        self._pos = pos
        self._limit = pos
        self._published = pos
        self._segment_end = segment_end

    def __deinit__(deinit self):
        self._state.ptr()[].pins.leave(
            Self._Segment.index(self._segment_end - 1)
        )

    def unsubscribe(deinit self):
        """Consume the endpoint and immediately release its segment pin."""
        self^.__deinit__()

    def _prepare(mut self) -> Bool:
        if self._pos == self._limit:
            var state = self._state.ptr()
            if self._pos == self._published:
                var end = Self._Publication.sample(state[].data, self._pos)
                if end - self._pos - 1 >= UInt64(Self.capacity):
                    return False
                self._published = end
            if self._pos == self._segment_end:
                state[].pins.transfer(
                    Self._Segment.index(self._pos - 1),
                    Self._Segment.index(self._pos),
                )
                self._segment_end += Self._Segment.size
            self._limit = self._pos + min(
                self._segment_end - self._pos, self._published - self._pos
            )
        return True

    def try_consume(mut self, consume: Some[def(Self.T)]) -> Bool:
        """Inspect a shared record while its segment remains pinned."""
        def visit[o: ImmOrigin](ref[o] value: Self.T) {imm consume}:
            consume(value)

        return self.try_consume_ref(visit)

    def try_consume_ref[F: def[o: ImmOrigin](ref[o] Self.T)](
        mut self, inspect: F
    ) -> Bool:
        """Lend an immutable slot reference under the reader's segment pin."""
        if not self._prepare():
            return False
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        _inspect_slot(self._state.ptr()[].data.slot(index).as_imm(), inspect)
        self._pos += 1
        return True

    def try_pop(mut self) -> Optional[Self.T]:
        """Copy a record. Other subscribers may still be reading the same slot.
        """
        if not self._prepare():
            return None
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        var value = self._state.ptr()[].data.slot(index)[].copy()
        self._pos += 1
        return {value^}

    def consume_batch[
        F: def[o: ImmOrigin](ImmSpan[Self.T, o])
    ](mut self, maximum: Int, consume: F) -> Int:
        """Lend one contiguous prefix through the callback, then advance."""
        if maximum <= 0 or not self._prepare():
            return 0
        var count = min(maximum, Int(self._limit - self._pos))
        var index = Int(self._pos & UInt64(Self.capacity - 1))
        var base = self._state.ptr()[].data.slot(index)
        # Bind the span to this invocation, not to the allocation's lifetime.
        var loan = 0
        consume(
            Span(
                unsafe_ptr=base.unsafe_origin_cast[origin_of(loan)]().as_imm(),
                length=count,
            )
        )
        self._pos += UInt64(count)
        return count


@fieldwise_init
struct _Subscriptions[
    T: Copyable & Deinitable, capacity: Int, segments: Int, block: Int
](Copyable):
    comptime _Segment = _Geometry[Self.capacity, Self.segments]
    comptime _Endpoint = _Reader[
        Self.T, Self.capacity, Self.segments, Self.block
    ]
    var _state: ArcPointer[_State[Self.T]]

    def try_subscribe(self) -> Optional[Self._Endpoint]:
        """Join at a live tail. Retry if admission races another registration or a rotation.
        """
        var state = self._state.ptr()
        var index = state[].pins.try_join()
        if index < 0:
            return None
        # A successful pin CAS may belong to a later incarnation than the one
        # initially observed. Read both the incarnation start and tail afterwards.
        var begin = state[].pins.begin(index)
        var pos = state[].data.load(0)
        var end = begin + Self._Segment.size
        if pos != begin:
            var last = pos - 1
            var target = Self._Segment.index(last)
            if index != target:
                state[].pins.transfer(index, target)
            end = (last | (Self._Segment.size - 1)) + 1
        return {Self._Endpoint(self._state.copy(), pos, end)}


struct SpmcBroadcastQueue[
    T: Copyable & Deinitable,
    capacity: Int,
    segments: Int = min(4, capacity),
    block: Int = min(8, capacity // segments),
]:
    """Lossless single-writer broadcast for self-contained trivially copyable values.

    Each subscription starts at its own observed tail. A slow subscriber holds
    back reuse of its segment until it advances or its endpoint is destroyed.
    Payloads with pointers require their pointees to support concurrent reads.

    Parameters:
        T: Trivially copyable and trivially deinitializable payload type.
        capacity: Number of slots, a power of two of at least two.
        segments: Number of reclamation segments, a power of two from two
            through the capacity.
        block: Slots per coarse publication step, a positive power of two
            that fits in one segment.
    """

    comptime Writer = _Writer[Self.T, Self.capacity, Self.segments, Self.block]
    """The sole producer. Publish values with `try_push`, construct them with
    `try_emplace` or `try_fill_slot`, or publish a batch with `write_batch`
    or `produce_up_to`.
    """
    comptime Reader = _Reader[Self.T, Self.capacity, Self.segments, Self.block]
    """A subscriber that copies values with `try_pop` or inspects them with
    `try_consume`. Borrow the slot with `try_consume_ref` or a contiguous span
    with `consume_batch`. Destroy it or call `unsubscribe()` to release its pin.
    """
    comptime Subscriptions = _Subscriptions[
        Self.T, Self.capacity, Self.segments, Self.block
    ]
    """A copyable handle. Its `try_subscribe()` returns an optional reader
    and can be retried if registration races a segment change or another join.
    """

    @staticmethod
    def create() -> BroadcastEndpoints[Self.Writer, Self.Subscriptions]:
        """Create an empty broadcast queue.

        Returns:
            The sole writer and a subscription handle. Subscribe before
            publishing to receive the first item.
        """
        return Self._create_at(0)

    @staticmethod
    def _create_at(
        start: UInt64,
    ) -> BroadcastEndpoints[Self.Writer, Self.Subscriptions]:
        comptime assert (
            IsTriviallyCopyable[Self.T] and IsTriviallyDeinitable[Self.T]
        )
        comptime assert (
            Self.capacity >= 2 and (Self.capacity & (Self.capacity - 1)) == 0
        )
        comptime assert Self.capacity <= Int.MAX // max(1, size_of[Self.T]())
        comptime assert (
            2 <= Self.segments <= Self.capacity
            and (Self.segments & (Self.segments - 1)) == 0
        )
        comptime assert (
            0 < Self.block <= Self.capacity // Self.segments
            and (Self.block & (Self.block - 1)) == 0
        )
        debug_assert(
            (start & UInt64(Self.capacity - 1)) == 0,
            "unaligned initial queue position",
        )
        var state = ArcPointer(
            _State[Self.T](Self.capacity, Self.segments, start)
        )
        return BroadcastEndpoints(
            Self.Writer(state.copy(), start), Self.Subscriptions(state^)
        )
