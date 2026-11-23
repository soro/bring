from std.testing import assert_equal, assert_false, assert_true
from bring.queues.spsc import SpscBatch, TwoTierSpscQueue, _SpscQueue


struct _Payload(Copyable):
    var data: Array[UInt64, 64]
    var constructed_at: Int

    def __init__(out self, number: UInt64):
        self.data = {fill = number}
        self.constructed_at = Int(Pointer(to=self.data))


def test_construct_at_final_address[two_tier: Bool]() raises:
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

    var stored_at = 0
    var read_at = 0
    var data = UInt64(0)

    def check(value: _Payload) {mut}:
        stored_at = value.constructed_at
        read_at = Int(Pointer(to=value.data))
        data = value.data[63]

    assert_true(q.reader.try_consume(check))
    # The constructor and borrowed read must address the same ring slot.
    assert_equal(read_at, stored_at)
    assert_equal(stored_at % 64, 0)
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


def main() raises:
    comptime for two_tier in [False, True]:
        test_construct_at_final_address[two_tier]()
        test_partial_batches[two_tier]()
    test_coarse_and_exact_windows()
