"""Deterministic claim, completion, exhaustion and cursor-recycling cases."""

from std.atomic import Atomic
from std.testing import assert_equal, assert_false, assert_true
from bring.queues.mpmc import MaskedMpmcQueue, MpmcStatus, RotatingMaskedMpmcQueue


struct _Payload(Copyable):
    var data: Array[UInt64, 64]
    var constructed_at: Int

    def __init__(out self, value: UInt64):
        self.data = {fill = value}
        self.constructed_at = Int(Pointer(to=self.data))


def test_in_place() raises:
    var queue = MaskedMpmcQueue[_Payload, 1, 1, 1].create()
    var calls = 0

    def make() {mut} -> _Payload:
        calls += 1
        return _Payload(UInt64(calls))

    var stored_in_place = False

    def check(payload: _Payload) {mut}:
        stored_in_place = (
            Int(Pointer(to=payload.data)) == payload.constructed_at and payload.data[63] == 1
        )

    assert_true(queue.writers[0].try_emplace(make) == MpmcStatus.SUCCESS)
    assert_true(queue.writers[0].try_emplace(make) == MpmcStatus.UNAVAILABLE)
    assert_equal(calls, 1)
    assert_true(queue.readers[0].try_consume(check) == MpmcStatus.SUCCESS)
    assert_true(stored_in_place)
    assert_true(queue.readers[0].try_consume(check) == MpmcStatus.UNAVAILABLE)


def test_unpublished_claim() raises:
    var queue = MaskedMpmcQueue[Int, 8, 2, 2, 4].create()
    var early = queue.writers.pop()
    var later = queue.writers.pop()
    var first = queue.readers.pop()
    var second = queue.readers.pop()
    var later_published = MpmcStatus.UNAVAILABLE
    var observed = -1
    var advanced = True
    assert_true(early.try_push(0) == MpmcStatus.SUCCESS)

    def make_one() {mut} -> Int:
        # Complete ticket two while the factory still holds ticket one.
        later_published = later.try_push(2)
        observed = first.try_pop().value()
        advanced = Bool(second.try_pop())
        return 1

    assert_true(early.try_emplace(make_one) == MpmcStatus.SUCCESS)
    assert_true(later_published == MpmcStatus.SUCCESS)
    assert_equal(observed, 0)
    assert_false(advanced)
    assert_equal(second.try_pop().value(), 1)
    assert_equal(first.try_pop().value(), 2)


def test_final_ticket_and_reset() raises:
    comptime Queue = MaskedMpmcQueue[Int, 4, 2, 2, 2]
    var queue = Queue.create()
    assert_equal(Queue.TICKET_LIMIT, UInt64.MAX - 3)
    # Seed the empty ring at the start of its actual last lap. No shortened
    # limit or alternate queue implementation is involved.
    var begin = Queue.TICKET_LIMIT - 4
    var state = queue._owner.ptr()
    Atomic[UInt64].store[ordering=.RELAXED](state[]._cursor(0, True), begin)
    Atomic[UInt64].store[ordering=.RELAXED](state[]._cursor(0, False), begin)
    for i in range(2):
        var preceding = begin - 4 + UInt64(i * 2)
        var completed = ((preceding // 4) << 2) | 3
        Atomic[UInt64].store[ordering=.RELEASE](state[]._word(2, preceding), completed)
    for i in range(4):
        assert_true(queue.writers[i % 2].try_push(i) == MpmcStatus.SUCCESS)
    assert_true(queue.writers[0].try_push(4) == MpmcStatus.EXHAUSTED)
    assert_false(queue.try_reset_quiescent())
    for i in range(4):
        assert_equal(queue.readers[i % 2].try_pop().value(), i)
    assert_true(queue.readers[0].try_consume(lambda (i: Int): None) == MpmcStatus.EXHAUSTED)
    assert_true(queue.try_reset_quiescent())
    assert_false(Bool(queue.readers[1].try_pop()))
    assert_true(queue.writers[1].try_push(42) == MpmcStatus.SUCCESS)
    assert_equal(queue.readers[0].try_pop().value(), 42)


def test_mixed_bundles() raises:
    comptime Queue = MaskedMpmcQueue[Int, 8, 2, 2]
    var a = Queue.create()
    var b = Queue.create()
    var writer = a.writers.pop()
    assert_false(a.try_reset_quiescent())
    a.writers.append(b.writers.pop())
    assert_false(a.try_reset_quiescent())
    b.writers.append(a.writers.pop())
    a.writers.append(writer^)
    assert_true(a.try_reset_quiescent())
    assert_true(b.try_reset_quiescent())
    # Duplicate rows cannot be produced by moving public endpoints. Verify the
    # defensive check before restoring this deliberately corrupted fixture.
    var original_row = a.readers[0]._row
    a.readers[0]._row = a.readers[1]._row
    assert_false(a.try_reset_quiescent())
    a.readers[0]._row = original_row
    # Endpoint order is irrelevant to validating ownership.
    var last = a.readers.pop()
    var first = a.readers.pop()
    a.readers.append(last^)
    a.readers.append(first^)
    assert_true(a.try_reset_quiescent())


def test_rotation_waits_for_callbacks() raises:
    comptime Queue = RotatingMaskedMpmcQueue[Int, 4, 2, 2, 2, 1]
    var queue = Queue.create()
    var writer = queue.writers.pop()
    var early = queue.readers.pop()
    var later = queue.readers.pop()
    for i in range(4):
        assert_true(writer.try_push(i) == MpmcStatus.SUCCESS)

    var blocked = MpmcStatus.SUCCESS
    var unchanged = False
    var ordered = True

    def hold(first: Int) {mut}:
        for i in range(1, 4):
            ordered &= later.try_pop().value() == i
        blocked = writer.try_push(10)
        unchanged = first == 0

    assert_true(early.try_consume(hold) == MpmcStatus.SUCCESS)
    assert_true(ordered and unchanged)
    assert_true(blocked == MpmcStatus.UNAVAILABLE)
    # After acquiring all four releases, rotation succeeds and requests a retry.
    assert_true(writer.try_push(10) == MpmcStatus.CONTENDED)
    assert_true(writer.try_push(10) == MpmcStatus.SUCCESS)
    assert_true(early.try_consume(lambda (value: Int): None) == MpmcStatus.CONTENDED)
    assert_equal(early.try_pop().value(), 10)

    for i in range(1, 60):
        if i % 4 == 0:
            assert_true(writer.try_push(i) == MpmcStatus.CONTENDED)
        assert_true(writer.try_push(i) == MpmcStatus.SUCCESS)
        if i % 4 == 0:
            assert_false(Bool(early.try_pop()))
        assert_equal(early.try_pop().value(), i)
    # Idle endpoints keep their own old cursor pair bound across many epochs.
    assert_true(queue.writers[0].try_push(61) == MpmcStatus.CONTENDED)
    # The active epoch itself is full. The second attempt rotates it.
    assert_true(queue.writers[0].try_push(61) == MpmcStatus.CONTENDED)
    assert_true(queue.writers[0].try_push(61) == MpmcStatus.SUCCESS)
    assert_false(Bool(later.try_pop()))
    assert_equal(later.try_pop().value(), 61)


def main() raises:
    test_in_place()
    test_unpublished_claim()
    test_final_ticket_and_reset()
    test_mixed_bundles()
    test_rotation_waits_for_callbacks()
