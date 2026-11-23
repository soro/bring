"""Segment pins for single-producer broadcasts with dynamic registration."""

from std.atomic import Atomic
from std.memory import Allocation, Layout, alloc, dealloc
from std.os import abort
from std.sys import size_of


@align(64)
@fieldwise_init
struct _Segment(Movable):
    var pins: UInt64
    # The typed queue stores the logical start of this incarnation here.
    var begin: UInt64


struct SegmentPins(Movable):
    """One registration slot per reader and one pin on its current segment."""

    comptime _closed = UInt64(1) << 63
    var _words: Allocation[_Segment]
    var _segments: Int

    def __init__(out self, segments: Int, start: UInt64 = 0):
        if segments < 2 or segments > Int.MAX // size_of[_Segment]() - 1:
            abort("segment metadata exceeds addressable memory")
        self._segments = segments
        # The last line counts registrations and is cold outside join/leave.
        self._words = alloc(Layout[_Segment](count=segments + 1))
        for i in range(segments + 1):
            var initial = Self._closed if 0 < i < segments else UInt64(0)
            self._words.unsafe_ptr().unsafe_offset(i).unsafe_write(
                _Segment(initial, start)
            )

    def __deinit__(deinit self):
        dealloc(self._words^)

    def _word(
        self, index: Int
    ) -> type_of(
        Pointer(to=self._words.unsafe_ptr()[].pins).unsafe_mut_cast[True]()
    ):
        var entry = self._words.unsafe_ptr().unsafe_offset(index)
        # Every concurrent access to this field is atomic.
        return Pointer(to=entry[].pins).unsafe_mut_cast[True]()

    def reusable(self, index: Int) -> Bool:
        return (
            Atomic[UInt64].load[ordering=.ACQUIRE](self._word(index))
            == Self._closed
        )

    def close(self, index: Int):
        # Only the producer closes the current open segment, exactly once.
        # The global admission cap keeps pin increments below the closed bit.
        _ = Atomic[UInt64].fetch_add[ordering=.ACQUIRE_RELEASE](
            self._word(index), Self._closed
        )

    def open(self, index: Int):
        Atomic[UInt64].store[ordering=.RELEASE](self._word(index), 0)

    def open_at(self, index: Int, begin: UInt64):
        var entry = self._words.unsafe_ptr().unsafe_offset(index)
        Atomic[UInt64].store[ordering=.RELAXED](
            Pointer(to=entry[].begin).unsafe_mut_cast[True](), begin
        )
        self.open(index)

    def begin(self, index: Int) -> UInt64:
        var entry = self._words.unsafe_ptr().unsafe_offset(index)
        return Atomic[UInt64].load[ordering=.RELAXED](Pointer(to=entry[].begin))

    def try_join(self) -> Int:
        """Pin an open incarnation. A concurrent admission or rotation may win.
        """
        var registrations = self._word(self._segments)
        var count = Atomic[UInt64].load[ordering=.RELAXED](registrations)
        if count == Self._closed - 1 or not Atomic[UInt64].compare_exchange[
            success_ordering=.RELAXED, failure_ordering=.RELAXED
        ](registrations, count, count + 1):
            return -1
        for index in range(self._segments):
            var word = self._word(index)
            var pins = Atomic[UInt64].load[ordering=.RELAXED](word)
            if pins < Self._closed and Atomic[UInt64].compare_exchange[
                success_ordering=.ACQUIRE, failure_ordering=.RELAXED
            ](word, pins, pins + 1):
                return index
        _ = Atomic[UInt64].fetch_add[ordering=.RELAXED](
            registrations, UInt64.MAX
        )
        return -1

    def transfer(self, previous: Int, current: Int):
        # The predecessor pin plus acquired publication keeps the successor
        # from being recycled, even if it is already closed to new subscribers.
        _ = Atomic[UInt64].fetch_add[ordering=.RELAXED](self._word(current), 1)
        _ = Atomic[UInt64].fetch_add[ordering=.RELEASE](
            self._word(previous), UInt64.MAX
        )

    def leave(self, index: Int):
        _ = Atomic[UInt64].fetch_add[ordering=.RELEASE](
            self._word(index), UInt64.MAX
        )
        _ = Atomic[UInt64].fetch_add[ordering=.RELAXED](
            self._word(self._segments), UInt64.MAX
        )


@fieldwise_init
struct BroadcastEndpoints[W: Movable & Deinitable, S: Movable & Deinitable](
    Movable
):
    var writer: Self.W
    var subscriptions: Self.S

    def split(deinit self, use: Some[def(var Self.W, var Self.S)]):
        """Give the unique writer and the subscription handle to use."""
        use(self.writer^, self.subscriptions^)
