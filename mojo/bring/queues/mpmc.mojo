"""Bounded MPMC work queues with one completion-mask row per endpoint.

Call `create()` and move an endpoint from `writers` or `readers` to each
worker. Exactly one reader claims each published item. A writer can copy a
value with `try_push`, call a factory with `try_emplace`, or fill a
default-initialized slot with `try_fill_slot`. A reader can take the value
with `try_pop`, inspect it with `try_consume`, or borrow the slot itself with
`try_consume_ref`.
Callbacks run after a successful claim and must return before the endpoint
can finish that ticket. `try_pop` returns an optional. The other operations
report the result with `MpmcStatus`.
"""

from std.atomic import Atomic
from std.bit import count_trailing_zeros
from std.memory import Allocation, ArcPointer, Layout, alloc, dealloc
from std.sys import align_of, size_of
from std.traits import IsTriviallyCopyable, IsTriviallyDeinitable

from ._storage import _fill_slot, _inspect_slot


@fieldwise_init
struct MpmcStatus(Equatable, TrivialRegisterPassable):
    """Result of one claim attempt. CONTENDED invites an immediate retry."""

    var _code: UInt8
    comptime SUCCESS = Self(0)
    """The endpoint completed its operation."""
    comptime UNAVAILABLE = Self(1)
    """The required slot or the next ticket interval is not ready."""
    comptime CONTENDED = Self(2)
    """Retry after competition for a claim or a ticket-interval handoff."""
    comptime EXHAUSTED = Self(3)
    """The endpoint of a manually reset queue reached its ticket limit."""


@align(64)
@fieldwise_init
struct _Cursor(Movable):
    var ticket: UInt64


struct _State[T: Copyable & Deinitable, capacity: Int, block: Int](Movable):
    comptime _alignment = max(align_of[Self.T](), 64)
    comptime _columns = 2 * (Self.capacity // Self.block)
    comptime _stride = (Self._columns + 7) & ~7
    comptime _mask = (UInt64(1) << UInt64(Self.block)) - 1
    comptime _max_laps = min(
        UInt64.MAX >> UInt64(Self.block), UInt64.MAX // UInt64(Self.capacity)
    )

    var _slots: Allocation[Self.T, alignment=.of_bytes[Self._alignment]()]
    var _rows: Allocation[UInt64, alignment=.of_bytes[64]()]
    var _cursors: Allocation[_Cursor]

    def __init__(out self, endpoints: Int, pairs: Int):
        self._slots = alloc(
            Layout[Self.T, alignment=.of_bytes[Self._alignment]()](count=Self.capacity)
        )
        # Rotation bookkeeping follows the cache-line-padded completion rows.
        var row_words = endpoints * Self._stride
        var words = row_words + (pairs + 2 if pairs > 1 else 0)
        self._rows = alloc(Layout[UInt64, alignment=.of_bytes[64]()](count=words))
        for i in range(words):
            self._rows.unsafe_ptr().unsafe_offset(i).unsafe_write(UInt64(0))
        self._cursors = alloc(Layout[_Cursor](count=2 * pairs))
        for i in range(2 * pairs):
            self._cursors.unsafe_ptr().unsafe_offset(i).unsafe_write(_Cursor(0))
        if pairs > 1:
            # try-lock, active pair, then one count per pair.
            self._rows.unsafe_ptr().unsafe_offset(row_words + 2)[] = UInt64(endpoints)

    def __deinit__(deinit self):
        dealloc(self._slots^)
        dealloc(self._rows^)
        dealloc(self._cursors^)

    def _cursor(self, pair: Int, writing: Bool) -> Pointer[UInt64, MutUntrackedOrigin]:
        var cell = self._cursors.unsafe_ptr().unsafe_offset(pair * 2 + Int(not writing))
        return (
            Pointer(to=cell[].ticket)
            .unsafe_mut_cast[True]()
            .unsafe_origin_cast[MutUntrackedOrigin]()
        )

    def _word(self, row: Int, ticket: UInt64) -> Pointer[UInt64, MutUntrackedOrigin]:
        var column = Int((ticket // UInt64(Self.block)) & UInt64(Self._columns - 1))
        return (
            self._rows.unsafe_ptr()
            .unsafe_offset(row * Self._stride + column)
            .unsafe_mut_cast[True]()
            .unsafe_origin_cast[MutUntrackedOrigin]()
        )

    def _slot(
        self, ticket: UInt64
    ) -> type_of(self._slots.unsafe_ptr().unsafe_mut_cast[True]()):
        var index = Int(ticket & UInt64(Self.capacity - 1))
        return self._slots.unsafe_ptr().unsafe_offset(index).unsafe_mut_cast[True]()

    def _acquire(self, first_row: Int, count: Int, ticket: UInt64) -> UInt64:
        var observed = UInt64(0)
        var lap = ticket // UInt64(Self.capacity)
        var first = self._word(first_row, ticket)
        for i in range(count):
            var word = Atomic[UInt64].load[ordering=.ACQUIRE](
                first.unsafe_offset(i * Self._stride)
            )
            if word >> UInt64(Self.block) == lap:
                observed |= word
        return observed & Self._mask

    def _clear(self, pair: Int, endpoints: Int):
        Atomic[UInt64].store[ordering=.RELAXED](self._cursor(pair, True), 0)
        Atomic[UInt64].store[ordering=.RELAXED](self._cursor(pair, False), 0)
        var rows = self._word(0, 0)
        for i in range(endpoints * Self._stride):
            # Endpoints bound to a saturated pair may still be scanning rows.
            Atomic[UInt64].store[ordering=.RELAXED](rows.unsafe_offset(i), 0)

    def _advance_locked(
        self,
        bindings: Pointer[UInt64, MutUntrackedOrigin],
        mut bound: Int,
        writers: Int,
        readers: Int,
        limit: UInt64,
    ) -> MpmcStatus:
        # Only the try-lock owner can inspect or change active and the counts.
        var active_slot = bindings.unsafe_offset(1)
        var active = Int(active_slot[])
        var counts = bindings.unsafe_offset(2)
        if bound == active:
            if Atomic[UInt64].load[ordering=.RELAXED](self._cursor(bound, False)) != limit:
                return MpmcStatus.UNAVAILABLE
            # The last claim does not prove all reader callbacks have returned.
            for i in range(Self.capacity // Self.block):
                var ticket = limit - UInt64(Self.capacity) + UInt64(i * Self.block)
                if self._acquire(writers, readers, ticket) != Self._mask:
                    return MpmcStatus.UNAVAILABLE
            # There is one more cursor pair than endpoint bindings.
            active = 0
            while counts.unsafe_offset(active)[] != 0:
                active += 1
            self._clear(active, writers + readers)
            active_slot[] = UInt64(active)

        counts.unsafe_offset(bound)[] -= 1
        counts.unsafe_offset(active)[] += 1
        bound = active
        return MpmcStatus.CONTENDED

    def _advance(
        self, mut bound: Int, writers: Int, readers: Int, limit: UInt64
    ) -> MpmcStatus:
        var lock = self._word(0, 0).unsafe_offset((writers + readers) * Self._stride)
        var unlocked = UInt64(0)
        if not Atomic[UInt64].compare_exchange[
            success_ordering=.ACQUIRE, failure_ordering=.RELAXED
        ](lock, unlocked, 1):
            return MpmcStatus.CONTENDED
        var result = self._advance_locked(lock, bound, writers, readers, limit)
        Atomic[UInt64].store[ordering=.RELEASE](lock, 0)
        return result


@align(64)
struct _Endpoint[
    T: Copyable & Deinitable,
    capacity: Int,
    writers: Int,
    readers: Int,
    block: Int,
    epoch_laps: Int,
    rotating: Bool,
    writing: Bool,
](Movable):
    comptime _Storage = _State[Self.T, Self.capacity, Self.block]
    comptime _limit = (
        UInt64(Self.epoch_laps) if Self.epoch_laps else Self._Storage._max_laps
    ) * UInt64(Self.capacity)
    var _owner: ArcPointer[Self._Storage]
    var _row: Int
    var _pair: Int
    var _claim_end: UInt64
    var _bits: UInt64
    # Both cached pointers refer to fixed allocations kept alive by _owner.
    var _target: Pointer[UInt64, MutUntrackedOrigin]
    var _cursor: Pointer[UInt64, MutUntrackedOrigin]

    @doc_hidden
    def __init__(out self, *, var unsafe_owner: ArcPointer[Self._Storage], row: Int):
        """Require the unique role for this completion row in a fresh queue."""
        self._owner = unsafe_owner^
        self._row = row
        self._pair = 0
        self._claim_end = 0
        self._bits = 0
        self._target = self._owner.ptr()[]._word(row, 0)
        self._cursor = self._owner.ptr()[]._cursor(0, Self.writing)

    # Keep rotation outside the claim path. Passing the borrowed pointer keeps
    # Mojo 1.2 from spilling the whole aligned endpoint at each ordinary claim.
    @staticmethod
    @no_inline
    def _advance_epoch[o: MutOrigin](endpoint: Pointer[Self, o]) -> MpmcStatus:
        ref self = endpoint[]
        var old = self._pair
        var result = self._owner.ptr()[]._advance(
            self._pair, Self.writers, Self.readers, Self._limit
        )
        if self._pair != old:
            self._claim_end = 0
            self._cursor = self._owner.ptr()[]._cursor(self._pair, Self.writing)
        return result

    def _refresh(mut self, ticket: UInt64) -> MpmcStatus:
        if ticket == Self._limit:
            comptime if Self.rotating:
                return Self._advance_epoch(Pointer(to=self))
            else:
                return MpmcStatus.EXHAUSTED
        comptime width = UInt64(Self.block)
        var start = ticket & ~(width - 1)
        var end = start + width
        if not Self.writing or ticket >= UInt64(Self.capacity):
            var available: UInt64
            comptime if Self.writing:
                available = self._owner.ptr()[]._acquire(
                    Self.writers, Self.readers, ticket - UInt64(Self.capacity)
                )
            else:
                available = self._owner.ptr()[]._acquire(0, Self.writers, ticket)
            # At most 32 low bits are set, so the inverted suffix is nonzero.
            end = ticket + count_trailing_zeros(~(available >> (ticket & (width - 1))))
            if end == ticket:
                return MpmcStatus.UNAVAILABLE
        if self._claim_end <= start:
            self._bits = (ticket // UInt64(Self.capacity)) << UInt64(Self.block)
            self._target = self._owner.ptr()[]._word(self._row, ticket)
        self._claim_end = end
        return MpmcStatus.SUCCESS

    def _claim(mut self, mut ticket: UInt64) -> MpmcStatus:
        ticket = Atomic[UInt64].load[ordering=.RELAXED](self._cursor)
        if ticket >= self._claim_end:
            var result = self._refresh(ticket)
            if result != MpmcStatus.SUCCESS:
                return result
        # Peers' mask releases already transferred the slot. This CAS only
        # chooses which endpoint owns the ticket.
        var expected = ticket
        if Atomic[UInt64].compare_exchange[
            success_ordering=.RELAXED, failure_ordering=.RELAXED
        ](self._cursor, expected, ticket + 1):
            return MpmcStatus.SUCCESS
        return MpmcStatus.CONTENDED

    def _complete(mut self, ticket: UInt64):
        self._bits |= UInt64(1) << (ticket & UInt64(Self.block - 1))
        Atomic[UInt64].store[ordering=.RELEASE](self._target, self._bits)

    def try_emplace(mut self, make: Some[def() -> Self.T]) -> MpmcStatus where Self.writing:
        """Claim a ticket, call the factory, and publish its result."""
        var ticket = UInt64(0)
        var result = self._claim(ticket)
        if result == MpmcStatus.SUCCESS:
            self._owner.ptr()[]._slot(ticket).unsafe_write(init_with=make)
            self._complete(ticket)
        return result

    def try_fill_slot(
        mut self, fill: Some[def(mut Self.T)]
    ) -> MpmcStatus where Self.writing and conforms_to(Self.T, Defaultable):
        """Lend the default-initialized slot, then complete its ticket."""
        var ticket = UInt64(0)
        var result = self._claim(ticket)
        if result == MpmcStatus.SUCCESS:
            _fill_slot(self._owner.ptr()[]._slot(ticket), fill)
            self._complete(ticket)
        return result

    def try_push(mut self, value: Self.T) -> MpmcStatus where Self.writing:
        return self.try_emplace(lambda () -> Self.T: value.copy())

    def try_consume(mut self, consume: Some[def(Self.T)]) -> MpmcStatus where not Self.writing:
        """Inspect one claimed value. Reuse waits for callback return."""
        def visit[o: ImmOrigin](ref[o] value: Self.T) {imm consume}:
            consume(value)

        return self.try_consume_ref(visit)

    def try_consume_ref[F: def[o: ImmOrigin](ref[o] Self.T)](
        mut self, inspect: F
    ) -> MpmcStatus where not Self.writing:
        """Lend an immutable reference to the claimed slot until inspect returns."""
        var ticket = UInt64(0)
        var result = self._claim(ticket)
        if result == MpmcStatus.SUCCESS:
            var slot = self._owner.ptr()[]._slot(ticket)
            _inspect_slot(slot.as_imm(), inspect)
            slot.unsafe_deinit_pointee()
            self._complete(ticket)
        return result

    def try_pop(mut self) -> Optional[Self.T] where not Self.writing:
        """Return a value on success. Use try_consume for the precise status."""
        var ticket = UInt64(0)
        if self._claim(ticket) != MpmcStatus.SUCCESS:
            return None
        var value = self._owner.ptr()[]._slot(ticket).unsafe_take_pointee()
        self._complete(ticket)
        return {value^}


struct _MaskedQueue[
    T: Copyable & Deinitable,
    capacity: Int,
    producer_count: Int,
    consumer_count: Int,
    block: Int,
    epoch_laps: Int,
    rotating: Bool,
](Movable):
    comptime _Storage = _State[Self.T, Self.capacity, Self.block]
    comptime Writer = _Endpoint[
        Self.T,
        Self.capacity,
        Self.producer_count,
        Self.consumer_count,
        Self.block,
        Self.epoch_laps,
        Self.rotating,
        True,
    ]
    comptime Reader = _Endpoint[
        Self.T,
        Self.capacity,
        Self.producer_count,
        Self.consumer_count,
        Self.block,
        Self.epoch_laps,
        Self.rotating,
        False,
    ]
    comptime TICKET_LIMIT = Self.Writer._limit

    var writers: List[Self.Writer]
    var readers: List[Self.Reader]
    var _owner: ArcPointer[Self._Storage]

    @staticmethod
    def create() -> Self:
        return Self()

    def __init__(out self):
        comptime assert IsTriviallyCopyable[Self.T] and IsTriviallyDeinitable[Self.T]
        comptime assert Self.capacity > 0 and (Self.capacity & (Self.capacity - 1)) == 0
        comptime assert (
            Self.block > 0
            and Self.block <= min(32, Self.capacity)
            and (Self.block & (Self.block - 1)) == 0
        )
        comptime assert (
            Self.epoch_laps >= 0 and UInt64(Self.epoch_laps) <= Self._Storage._max_laps
        )
        comptime assert Self.producer_count > 0 and Self.consumer_count > 0
        comptime assert Self.producer_count < Int.MAX - Self.consumer_count
        comptime endpoints = Self.producer_count + Self.consumer_count
        comptime assert Self.capacity <= Int.MAX // max(1, size_of[Self.T]())
        comptime assert Self.capacity // Self.block <= (Int.MAX // 8 - 7) // 2
        comptime assert endpoints <= Int.MAX // 8 // Self._Storage._stride
        comptime pairs = endpoints + 1 if Self.rotating else 1
        comptime assert pairs <= Int.MAX // (2 * size_of[_Cursor]())
        comptime assert (
            not Self.rotating or endpoints * Self._Storage._stride <= Int.MAX // 8 - pairs - 2
        )
        self._owner = ArcPointer(Self._Storage(endpoints, pairs))
        self.writers = List[Self.Writer](capacity=Self.producer_count)
        self.readers = List[Self.Reader](capacity=Self.consumer_count)
        for i in range(Self.producer_count):
            self.writers.append(Self.Writer(unsafe_owner=self._owner.copy(), row=i))
        for i in range(Self.consumer_count):
            self.readers.append(
                Self.Reader(unsafe_owner=self._owner.copy(), row=Self.producer_count + i)
            )

    def try_reset_quiescent(mut self) -> Bool where not Self.rotating:
        """Reset an empty queue with its complete set of uniquely owned endpoints."""
        if (
            len(self.writers) != Self.producer_count
            or len(self.readers) != Self.consumer_count
        ):
            return False
        var seen = List[Bool](length=Self.producer_count + Self.consumer_count, fill=False)
        for i in range(len(self.writers)):
            ref writer = self.writers[i]
            var row = writer._row
            if (
                Int(writer._owner.ptr()) != Int(self._owner.ptr())
                or row < 0
                or row >= Self.producer_count
                or seen[row]
            ):
                return False
            seen[row] = True
        for i in range(len(self.readers)):
            ref reader = self.readers[i]
            var row = reader._row
            if (
                Int(reader._owner.ptr()) != Int(self._owner.ptr())
                or row < Self.producer_count
                or row >= len(seen)
                or seen[row]
            ):
                return False
            seen[row] = True
        var state = self._owner.ptr()
        var write_ticket = Atomic[UInt64].load[ordering=.RELAXED](state[]._cursor(0, True))
        var read_ticket = Atomic[UInt64].load[ordering=.RELAXED](state[]._cursor(0, False))
        if write_ticket != read_ticket:
            return False
        state[]._clear(0, len(seen))
        for i in range(len(self.writers)):
            self.writers[i]._claim_end = 0
        for i in range(len(self.readers)):
            self.readers[i]._claim_end = 0
        return True


comptime ManualResetMpmcQueue[
    T: Copyable & Deinitable,
    capacity: Int,
    writers: Int,
    readers: Int,
    block: Int = min(32, capacity),
] = _MaskedQueue[T, capacity, writers, readers, block, 0, False]
"""A work-sharing queue with a finite ticket interval and caller-scheduled reset.

To call `try_reset_quiescent()`, drain the queue, synchronize with every worker,
and return every endpoint to its original queue.

Parameters:
    T: Trivially copyable and trivially deinitializable payload type.
    capacity: Number of slots, a positive power of two.
    writers: Number of producer endpoints, at least one.
    readers: Number of consumer endpoints, at least one.
    block: Slots tracked by a completion mask, a power of two from one
        through `min(32, capacity)`.
"""


comptime MpmcQueue[
    T: Copyable & Deinitable,
    capacity: Int,
    writers: Int,
    readers: Int,
    block: Int = min(32, capacity),
    epoch_laps: Int = 0,
] = _MaskedQueue[T, capacity, writers, readers, block, epoch_laps, True]
"""A work-sharing queue that rotates its ticket cursors automatically.

After readers release the final lap, the next interval uses a fresh cursor
pair. Each endpoint adopts the active pair when it next needs tickets.

Parameters:
    T: Trivially copyable and trivially deinitializable payload type.
    capacity: Number of slots, a positive power of two.
    writers: Number of producer endpoints, at least one.
    readers: Number of consumer endpoints, at least one.
    block: Slots tracked by a completion mask, a power of two from one
        through `min(32, capacity)`.
    epoch_laps: Complete queue laps per ticket interval. Zero selects the
        largest representable interval.
"""


comptime MaskedMpmcQueue = ManualResetMpmcQueue
"""Compatibility name for `ManualResetMpmcQueue`."""


comptime RotatingMaskedMpmcQueue = MpmcQueue
"""Explicit name for the rotating masked implementation of `MpmcQueue`."""
