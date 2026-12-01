"""Shared slot storage, publication words and scoped batch construction."""

from std.atomic import Atomic
from std.memory import Allocation, Layout, alloc, dealloc
from std.os import abort
from std.sys import align_of


def _fill_slot[T: Defaultable, o: MutOrigin](
    slot: Pointer[T, o], fill: Some[def(mut T)]
):
    # A mut argument may read any field before writing it.
    slot.unsafe_write(init_with=lambda () -> T: T())
    fill(slot[])


def _inspect_slot[
    T: AnyType, o: ImmOrigin, F: def[borrow: ImmOrigin](ref[borrow] T)
](slot: Pointer[T, o], inspect: F):
    # The queue retains the allocation. Only this invocation borrows the slot.
    var loan = 0
    inspect(slot.unsafe_origin_cast[ImmOrigin(origin_of(loan))]()[])


@align(64)
@fieldwise_init
struct _Counter(Movable):
    var value: UInt64


struct _Storage[T: Copyable & Deinitable](Movable):
    var _counters: Allocation[_Counter]
    comptime _slot_alignment = max(64, align_of[Self.T]())
    var _slots: Allocation[Self.T, alignment=.of_bytes[Self._slot_alignment]()]

    def __init__(out self, capacity: Int, line_count: Int, start: UInt64):
        self._counters = alloc(Layout[_Counter](count=line_count))
        for i in range(line_count):
            self._counters.unsafe_ptr().unsafe_offset(i).unsafe_write(
                _Counter(start)
            )
        self._slots = alloc(
            Layout[Self.T, alignment=.of_bytes[Self._slot_alignment]()](
                count=capacity
            )
        )

    def __deinit__(deinit self):
        dealloc(self._slots^)
        dealloc(self._counters^)

    def slot(self, index: Int) -> type_of(self._slots.unsafe_ptr()):
        return self._slots.unsafe_ptr().unsafe_offset(index)

    def exclusive_slot(
        self, index: Int
    ) -> type_of(self._slots.unsafe_ptr().unsafe_mut_cast[True]()):
        # An endpoint's acquired publication or reclamation window grants
        # exclusive access to this slot, even though the allocation is shared.
        return (
            self._slots.unsafe_ptr()
            .unsafe_offset(index)
            .unsafe_mut_cast[True]()
        )

    def load(self, index: Int) -> UInt64:
        var p = self._counters.unsafe_ptr().unsafe_offset(index)
        return Atomic[UInt64].load[ordering=.ACQUIRE](Pointer(to=p[].value))

    def store(self, index: Int, value: UInt64):
        var p = self._counters.unsafe_ptr().unsafe_offset(index)
        # Each word has exactly one writer. All concurrent accesses are atomic.
        Atomic[UInt64].store[ordering=.RELEASE](
            Pointer(to=p[].value).unsafe_mut_cast[True](), value
        )


struct _Publication[capacity: Int, block: Int, two_tier: Bool]:
    # For one-slot blocks the exact end is always a completed-block boundary.
    comptime has_coarse = Self.two_tier and Self.block > 1
    comptime lines = (
        1 + Int(Self.has_coarse)
        if Self.two_tier
        else min(8, Self.capacity // Self.block)
    )

    @staticmethod
    def publish[
        T: Copyable & Deinitable
    ](state: _Storage[T], start: UInt64, end: UInt64, count: Int):
        comptime if Self.two_tier:
            state.store(0, end)
            comptime if Self.has_coarse:
                var mask = UInt64(Self.block - 1)
                # True even when this prefix crosses the wrapped counter origin.
                if (end & mask) < UInt64(count):
                    state.store(1, end & ~mask)
        else:
            # A reader can acquire any touched bank to see the whole filled prefix.
            var first = start // UInt64(Self.block)
            var blocks = (
                Int(start & UInt64(Self.block - 1)) + count - 1
            ) // Self.block + 1
            for i in range(min(blocks, Self.lines)):
                state.store(
                    Int((first + UInt64(i)) & UInt64(Self.lines - 1)), end
                )

    @staticmethod
    def sample[
        T: Copyable & Deinitable
    ](state: _Storage[T], pos: UInt64) -> UInt64:
        comptime if Self.two_tier:
            comptime if Self.has_coarse:
                var boundary = state.load(1)
                # A forward distance in [1, capacity] covers the next slot.
                if boundary - pos - 1 < UInt64(Self.capacity):
                    return boundary
            return state.load(0)
        else:
            var bank = (pos // UInt64(Self.block)) & UInt64(Self.lines - 1)
            return state.load(Int(bank))


struct WriteBatch[T: Copyable & Deinitable, origin: MutOrigin](not Movable):
    """A contiguous destination valid only during the producer's callback."""

    var _base: Pointer[Self.T, Self.origin]
    var _length: Int
    var _filled: Int

    def __init__(
        out self, *, unsafe_base: Pointer[Self.T, Self.origin], length: Int
    ):
        """Require exclusive writable storage for length uninitialized elements.
        """
        self._base = unsafe_base
        self._length = length
        self._filled = 0

    def remaining(self) -> Int:
        return self._length - self._filled

    def try_emplace(mut self, make: Some[def() -> Self.T]) -> Bool:
        if self._filled == self._length:
            return False
        self._base.unsafe_offset(self._filled).unsafe_write(init_with=make)
        self._filled += 1
        return True

    def unsafe_spare_ptr(mut self) -> Pointer[Self.T, origin_of(self)]:
        """Borrow the destination for a synchronous foreign write.

        At most remaining() elements may be written. The foreign code must
        finish using the pointer before returning.
        """
        return self._base.unsafe_offset(self._filled).unsafe_origin_cast[
            origin_of(self)
        ]()

    def unsafe_advance(mut self, count: Int):
        """Record count complete values already initialized at the spare pointer.
        """
        if count < 0 or count > self.remaining():
            abort("initialized prefix exceeds writable queue span")
        self._filled += count

    def push(mut self, value: Self.T) -> Bool:
        if self._filled == self._length:
            return False
        self._base.unsafe_offset(self._filled).unsafe_write(copy=value)
        self._filled += 1
        return True
