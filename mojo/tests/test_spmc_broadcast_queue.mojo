from std.atomic import Atomic
from std.collections import ImmSpan, Span
from std.testing import assert_equal, assert_false, assert_true

from bring._pins import SegmentPins
from bring.queues import SpmcBroadcastQueue, WriteBatch


def test_failed_join_returns_registration() raises:
    comptime segments = 2
    var pins = SegmentPins(segments)
    # Stop a handoff after closing the predecessor and before opening its
    # successor. Joining reserves an admission but cannot pin either segment.
    pins.close(0)
    var registrations = pins._word(segments)
    assert_equal(pins.try_join(), -1)
    assert_equal(Atomic[UInt64].load[ordering=.RELAXED](registrations), 0)
    pins.open(1)
    assert_equal(pins.try_join(), 1)
    assert_equal(Atomic[UInt64].load[ordering=.RELAXED](registrations), 1)
    pins.leave(1)
    assert_equal(Atomic[UInt64].load[ordering=.RELAXED](registrations), 0)


def test_late_join_and_drop() raises:
    comptime Queue = SpmcBroadcastQueue[UInt64, 4, 2, 2]
    var q = Queue.create()
    var joins = q.subscriptions.copy()
    var first = joins.try_subscribe()
    var slow = first.take()
    assert_true(q.writer.try_push(0))
    assert_true(q.writer.try_push(1))

    # The previous segment is full and still open to joining.
    var second = joins.try_subscribe()
    var fast = second.take()
    assert_false(Bool(fast.try_pop()))
    assert_true(q.writer.try_push(2))
    assert_true(q.writer.try_push(3))
    assert_equal(fast.try_pop().value(), 2)
    assert_equal(fast.try_pop().value(), 3)
    assert_false(q.writer.try_push(4))
    assert_equal(slow.try_pop().value(), 0)
    assert_false(q.writer.try_push(4))

    # Moving the subscription transfers its single pin; dropping releases it.
    var moved = slow^
    assert_equal(moved.try_pop().value(), 1)
    assert_false(q.writer.try_push(4))
    moved^.unsubscribe()
    assert_true(q.writer.try_push(4))
    assert_equal(fast.try_pop().value(), 4)


def test_discard_occupied_optional() raises:
    var q = SpmcBroadcastQueue[UInt64, 4, 2].create()

    def occupy() raises {mut}:
        var held = q.subscriptions.try_subscribe()
        assert_true(Bool(held))
        for i in range(4):
            assert_true(q.writer.try_push(UInt64(i)))
        assert_false(q.writer.try_push(4))
        # Borrowing the contained reader leaves its destruction to Optional.
        assert_equal(held.value().try_pop().value(), 0)

    occupy()
    assert_true(q.writer.try_push(4))


def test_open_before_publication() raises:
    var q = SpmcBroadcastQueue[UInt64, 4, 2].create()
    var first: Array[UInt64, 3] = [0, 1, 2]
    assert_equal(q.writer.write_batch(Span(first)), 2)

    def skip[o: MutOrigin](mut batch: WriteBatch[UInt64, o]):
        pass

    # A zero-filled callback leaves the next segment open at the current tail.
    assert_equal(q.writer.produce_up_to(2, skip), 0)
    var opt = q.subscriptions.try_subscribe()
    var late = opt.take()
    assert_false(Bool(late.try_pop()))
    assert_true(q.writer.try_push(2))
    assert_true(q.writer.try_push(3))
    assert_true(q.writer.try_push(4))
    assert_true(q.writer.try_push(5))
    assert_false(q.writer.try_push(6))
    assert_equal(late.try_pop().value(), 2)
    assert_equal(late.try_pop().value(), 3)
    assert_equal(late.try_pop().value(), 4)
    assert_true(q.writer.try_push(6))


def test_unsigned_wrap_and_partial_batches[block: Int]() raises:
    comptime Queue = SpmcBroadcastQueue[UInt64, 8, 2, block]
    var q = Queue._create_at(UInt64.MAX - 7)
    var opt = q.subscriptions.try_subscribe()
    var reader = opt.take()
    var next = 0
    var target = 0
    var calls = 0

    def fill[o: MutOrigin](mut batch: WriteBatch[UInt64, o]) {mut}:
        calls += 1
        for _ in range(min(target, batch.remaining())):
            _ = batch.try_emplace(lambda () -> UInt64: UInt64(next))
            next += 1

    assert_equal(q.writer.produce_up_to(0, fill), 0)
    assert_equal(calls, 0)
    assert_equal(q.writer.produce_up_to(8, fill), 0)
    assert_equal(calls, 1)
    target = 3
    var seen = 0
    var sum = 0

    def check(items: ImmSpan[UInt64, _]) {mut}:
        for value in items:
            sum += Int(value)
            seen += 1

    for _ in range(8):
        var join = q.subscriptions.try_subscribe()
        var late = join.take()
        assert_false(Bool(late.try_pop()))
        var start = next
        for half in range(2):
            assert_equal(q.writer.produce_up_to(8, fill), 3)
            assert_equal(q.writer.produce_up_to(8, fill), 1)
            for i in range(4):
                assert_equal(
                    late.try_pop().value(), UInt64(start + 4 * half + i)
                )
            assert_equal(reader.consume_batch(0, check), 0)
            assert_equal(reader.consume_batch(8, check), 4)
            assert_equal(reader.consume_batch(8, check), 0)
        assert_equal(seen, next)
        assert_equal(sum, (next - 1) * next // 2)


struct _Payload(Copyable):
    var data: Array[UInt64, 24]

    def __init__(out self, n: UInt64):
        self.data = {fill = n}


def test_emplace_delivers_to_both_readers() raises:
    var q = SpmcBroadcastQueue[_Payload, 4, 2].create()
    var opt = q.subscriptions.try_subscribe()
    var r1 = opt.take()
    opt = q.subscriptions.try_subscribe()
    var r2 = opt.take()
    var calls = 0
    var observed = UInt64(0)

    def make() {mut} -> _Payload:
        calls += 1
        return _Payload(UInt64(calls))

    def inspect(item: _Payload) {mut}:
        observed = item.data[23]

    for _ in range(4):
        assert_true(q.writer.try_emplace(make))
    assert_false(q.writer.try_emplace(make))
    assert_equal(calls, 4)
    for i in range(4):
        assert_true(r1.try_consume(inspect))
        assert_equal(observed, UInt64(i + 1))
        observed = 0
        assert_true(r2.try_consume(inspect))
        assert_equal(observed, UInt64(i + 1))


def main() raises:
    test_failed_join_returns_registration()
    test_late_join_and_drop()
    test_discard_occupied_optional()
    test_open_before_publication()
    test_unsigned_wrap_and_partial_batches[1]()
    test_unsigned_wrap_and_partial_batches[2]()
    test_emplace_delivers_to_both_readers()
