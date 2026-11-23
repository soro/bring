from std.collections import ImmSpan, Span
from std.testing import assert_equal, assert_false, assert_true
from bring.queues.spsc import SpscBatch, TwoTierSpscQueue, _SpscQueue


struct _Payload(Copyable):
    var data: Array[UInt64, 64]

    def __init__(out self, number: UInt64):
        self.data = {fill = number}


def test_emplace_only_when_writable[two_tier: Bool]() raises:
    comptime Queue = _SpscQueue[_Payload, 2, 2, 1, two_tier]
    var q = Queue.create()
    var calls = 0

    def make() {mut} -> _Payload:
        calls += 1
        return _Payload(UInt64(calls))

    assert_true(q.writer.try_emplace(make))
    assert_true(q.writer.try_emplace(make))
    assert_false(q.writer.try_emplace(make))
    assert_equal(calls, 2)

    var data = UInt64(0)

    def check(value: _Payload) {mut}:
        data = value.data[63]

    assert_true(q.reader.try_consume(check))
    assert_equal(data, 1)
    assert_false(q.writer.try_emplace(make))
    q.reader.release()
    assert_true(q.writer.try_emplace(make))
    assert_equal(q.reader.try_pop().value().data[0], 2)
    assert_equal(q.reader.try_pop().value().data[0], 3)
    assert_false(Bool(q.reader.try_pop()))


def test_partial_batches[two_tier: Bool]() raises:
    comptime Queue = _SpscQueue[UInt64, 16, 4, 2, two_tier]
    var q = Queue._create_at(UInt64.MAX - 7)
    var calls = 0
    var offered = 0
    var start = 0
    var target = 0

    def fill[o: MutOrigin](mut batch: SpscBatch[UInt64, o]) {mut}:
        calls += 1
        offered = batch.remaining()
        for i in range(min(target, offered)):
            _ = batch.push(UInt64(start + i))

    assert_equal(q.writer.produce_up_to(0, fill), 0)
    assert_equal(calls, 0)
    assert_equal(q.writer.produce_up_to(15, fill), 0)
    assert_equal(calls, 1)
    assert_false(Bool(q.reader.try_pop()))

    # Start eight slots before the counter wraps. The offered range stops at
    # the ring end; short commits cross banks without publishing stale slots.
    target = 5
    assert_equal(q.writer.produce_up_to(16, fill), 5)
    assert_equal(offered, 8)
    start = 5
    assert_equal(q.writer.produce_up_to(16, fill), 3)
    assert_equal(offered, 3)
    start = 8
    target = 8
    assert_equal(q.writer.produce_up_to(16, fill), 8)
    assert_equal(q.writer.produce_up_to(16, fill), 0)
    assert_equal(calls, 4)
    for i in range(16):
        assert_equal(q.reader.try_pop().value(), UInt64(i))
    assert_false(Bool(q.reader.try_pop()))

    def driver_fill[o: MutOrigin](mut batch: SpscBatch[UInt64, o]):
        # Simulate a synchronous driver filling its first result only.
        batch.unsafe_spare_ptr().write(77)
        batch.unsafe_advance(1)
        _ = batch.try_emplace(lambda () -> UInt64: 78)

    assert_equal(q.writer.produce_up_to(8, driver_fill), 2)
    assert_equal(q.reader.try_pop().value(), 77)
    assert_equal(q.reader.try_pop().value(), 78)
    assert_false(Bool(q.reader.try_pop()))


def test_span_writes[two_tier: Bool]() raises:
    comptime Queue = _SpscQueue[UInt64, 8, 4, 1, two_tier]
    var q = Queue._create_at(UInt64.MAX - 3)
    var values: Array[UInt64, 10] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
    assert_equal(q.writer.write_batch(Span(values)[:0]), 0)
    assert_false(Bool(q.reader.try_pop()))

    # Four slots reach the physical ring end and wrap the position through zero.
    assert_equal(q.writer.write_batch(Span(values)), 4)
    values[0] = 99
    assert_equal(q.writer.write_batch(Span(values)[4:]), 4)
    assert_equal(q.writer.write_batch(Span(values)[8:]), 0)
    assert_equal(q.reader.try_pop().value(), 0)
    assert_equal(q.reader.try_pop().value(), 1)
    q.reader.release()
    assert_equal(q.writer.write_batch(Span(values)[8:]), 2)
    for i in range(2, 10):
        assert_equal(q.reader.try_pop().value(), UInt64(i))
    assert_false(Bool(q.reader.try_pop()))


def test_write_from_borrowed_batch[
    two_tier: Bool
](
    mut writer: _SpscQueue[UInt64, 8, 4, 1, two_tier].Writer,
    mut reader: _SpscQueue[UInt64, 8, 4, 1, two_tier].Reader,
) raises:
    var values: Array[UInt64, 2] = [37, 42]
    assert_equal(writer.write_batch(Span(values)), 2)
    var copied = 0

    def append(items: ImmSpan[UInt64, _]) {mut writer, mut copied}:
        copied = writer.write_batch(items)

    assert_equal(reader.consume_batch(2, append), 2)
    assert_equal(copied, 2)
    assert_equal(reader.try_pop().value(), 37)
    assert_equal(reader.try_pop().value(), 42)
    assert_false(Bool(reader.try_pop()))


def test_coarse_and_exact_windows() raises:
    var q = TwoTierSpscQueue[UInt64, 32, 2, 4].create()
    for i in range(11):
        assert_true(q.writer.try_push(UInt64(i)))
    # The coarse word covers eight values. The reader needs the exact word
    # only after that window runs out, including when fewer than a block remain.
    for i in range(8):
        assert_equal(q.reader.try_pop().value(), UInt64(i))
        assert_equal(q.reader._window.published, UInt64(8))
    for i in range(8, 11):
        assert_equal(q.reader.try_pop().value(), UInt64(i))
        assert_equal(q.reader._window.published, UInt64(11))
    assert_false(Bool(q.reader.try_pop()))


def test_batch_reads_across_segments_and_wrap[
    two_tier: Bool
](
    mut writer: _SpscQueue[UInt64, 16, 4, 1, two_tier].Writer,
    mut reader: _SpscQueue[UInt64, 16, 4, 1, two_tier].Reader,
) raises:
    var next = 0
    var seen = 0
    var calls = 0
    var ordered = True

    def fill[o: MutOrigin](mut batch: SpscBatch[UInt64, o]) {mut next}:
        for _ in range(batch.remaining()):
            _ = batch.push(UInt64(next))
            next += 1

    def read(items: ImmSpan[UInt64, _]) {mut}:
        calls += 1
        for value in items:
            ordered &= value == UInt64(seen)
            seen += 1

    assert_equal(reader.consume_batch(16, read), 0)
    # Fill both halves. Both publication policies can see all 16 records
    # from the starting bank or cursor, but only eight are contiguous.
    assert_equal(writer.produce_up_to(16, fill), 8)
    assert_equal(writer.produce_up_to(16, fill), 8)
    assert_equal(reader.consume_batch(0, read), 0)
    assert_equal(reader.consume_batch(-1, read), 0)
    assert_equal(calls, 0)
    var blocked = False

    def read_full(items: ImmSpan[UInt64, _]) {mut}:
        blocked = not writer.try_push(99)
        read(items)

    assert_equal(reader.consume_batch(16, read_full), 8)
    assert_true(blocked)
    # The borrow crossed the counter wrap and released exactly two segments.
    assert_equal(writer.produce_up_to(16, fill), 8)
    assert_false(writer.try_push(99))
    assert_equal(reader.consume_batch(3, read), 3)
    assert_false(writer.try_push(99))
    assert_equal(reader.try_pop().value(), UInt64(seen))
    seen += 1
    # A zero request leaves the scalar reader's deferred release alone.
    assert_equal(reader.consume_batch(0, read), 0)
    assert_false(writer.try_push(99))
    assert_equal(reader.consume_batch(4, read), 4)
    assert_equal(reader.consume_batch(16, read), 8)
    assert_equal(reader.consume_batch(16, read), 0)
    assert_equal(calls, 4)
    assert_equal(seen, 24)
    assert_true(ordered)


def test_batch_reclaims_from_partway_through_a_segment[two_tier: Bool]() raises:
    var q = _SpscQueue[UInt64, 8, 4, 1, two_tier]._create_at(1)

    def fill[o: MutOrigin](mut batch: SpscBatch[UInt64, o]):
        for _ in range(batch.remaining()):
            _ = batch.push(42)

    def read(items: ImmSpan[UInt64, _]):
        pass

    assert_equal(q.writer.produce_up_to(8, fill), 7)
    assert_equal(q.writer.produce_up_to(8, fill), 1)
    # Starting at position 1 leaves a single item before the boundary at 2.
    assert_equal(q.reader.consume_batch(1, read), 1)
    assert_true(q.writer.try_push(42))
    assert_false(q.writer.try_push(42))
    # The next batch crosses the aligned boundaries at 4 and 6.
    assert_equal(q.reader.consume_batch(4, read), 4)
    assert_equal(q.writer.produce_up_to(8, fill), 4)
    assert_false(q.writer.try_push(42))


def main() raises:
    comptime for two_tier in [False, True]:
        test_emplace_only_when_writable[two_tier]()
        test_partial_batches[two_tier]()
        test_span_writes[two_tier]()
        var borrowed = _SpscQueue[UInt64, 8, 4, 1, two_tier].create()
        test_write_from_borrowed_batch[two_tier](
            borrowed.writer, borrowed.reader
        )
        var q = _SpscQueue[UInt64, 16, 4, 1, two_tier]._create_at(
            UInt64.MAX - 7
        )
        test_batch_reads_across_segments_and_wrap[two_tier](q.writer, q.reader)
        test_batch_reclaims_from_partway_through_a_segment[two_tier]()
    test_coarse_and_exact_windows()
