from bring.buffers.spmc import (
    InlineHeaderSpmcByteRing,
    SizeWeightedSpmcByteRing,
    _Ring,
)
from std.collections import ImmSpan, MutSpan, Span
from std.testing import assert_equal, assert_false, assert_true


def test_pin_lifetimes[inline_headers: Bool]() raises:
    # An odd segment length exercises an inline header past the exact-fit payload.
    comptime Ring = _Ring[66, 2, inline_headers]
    var endpoints = Ring.create()
    ref writer = endpoints.writer
    var fast_join = endpoints.subscriptions.try_subscribe()
    var fast = fast_join.take()
    var lagging = endpoints.subscriptions.copy().try_subscribe()
    assert_true(Bool(lagging))
    assert_equal(Ring.max_record_size, 29)
    var fills = 0
    var zero_bytes = 0

    def paint(record: MutSpan[UInt8, _]) {mut}:
        fills += 1
        for i in range(len(record)):
            if record[i] == 0:
                zero_bytes += 1
            record[i] = 251

    var seen = 0
    var valid = True

    def read(record: ImmSpan[UInt8, _]) {mut}:
        seen += len(record)
        for byte in record:
            valid = valid and byte == 251

    assert_false(writer.try_write_with(-1, paint))
    assert_false(writer.try_write_with(30, paint))
    assert_false(fast.try_consume(read))
    assert_true(writer.try_write_with(29, paint))
    assert_true(fast.try_consume(read))
    assert_true(writer.try_write_with(29, paint))
    assert_true(fast.try_consume(read))
    assert_equal(zero_bytes, 58)
    # A second subscriber still pins the first segment, even after the fast
    # subscriber has crossed. Moving the optional must preserve that pin.
    var moved = lagging.take()
    assert_false(writer.try_write_with(1, paint))
    assert_equal(fills, 2)
    assert_equal(seen, 58)
    assert_true(valid)
    assert_true(moved.try_consume(read))
    # Consuming an exact-fit record keeps the pin until the next poll or drop.
    assert_false(writer.try_write_with(1, paint))
    moved^.unsubscribe()
    assert_true(writer.try_write_with(1, paint))
    assert_true(fast.try_consume(read))
    # The next inline header sits inside 0xfb bytes left by the first lap.
    assert_false(fast.try_consume(read))
    assert_equal(seen, 88)
    assert_true(valid)

    for i in range(100):
        var n = (i * 7) % 30
        assert_true(writer.try_write_with(n, paint))
        assert_true(fast.try_consume(read))
        assert_false(fast.try_consume(read))
    assert_true(valid)


def test_discard_subscription[inline_headers: Bool]() raises:
    comptime Ring = _Ring[32, 2, inline_headers]
    var endpoints = Ring.create()

    def fill(record: MutSpan[UInt8, _]):
        record.fill(1)

    # Leaving a successful Optional intact must release its reader when the
    # optional is reassigned, falls out of scope, or is discarded immediately.
    var held = endpoints.subscriptions.try_subscribe()
    assert_true(endpoints.writer.try_write_with(12, fill))
    assert_true(endpoints.writer.try_write_with(12, fill))
    assert_false(endpoints.writer.try_write_with(12, fill))
    assert_true(Bool(held))
    held = None
    assert_false(Bool(held))
    assert_true(endpoints.writer.try_write_with(12, fill))

    def join_and_leave() {imm} -> Bool:
        var transient = endpoints.subscriptions.try_subscribe()
        return Bool(transient)

    for _ in range(10):
        assert_true(join_and_leave())
        _ = endpoints.subscriptions.try_subscribe()
        assert_true(endpoints.writer.try_write_with(12, fill))


def record_size(ticket: Int) -> Int:
    # Straddle the size-weight threshold, force unaligned packed headers,
    # and include empty records among nonempty ones.
    var sizes: List[Int] = [0, 1, 123, 124, 289]
    return sizes[ticket % 5]


def test_late_registration[inline_headers: Bool]() raises:
    comptime Ring = _Ring[32768, 2, inline_headers]
    var endpoints = Ring.create()
    var early_join = endpoints.subscriptions.try_subscribe()
    var early = early_join.take()
    var ticket = 0

    def fill(record: MutSpan[UInt8, _]) {imm}:
        record.fill(UInt8(ticket))

    # Drive several bank rotations. The early reader will acquire a prefix;
    # the reader joining in the middle must reconstruct the same phase.
    for i in range(97):
        ticket = i
        assert_true(endpoints.writer.try_write_with(record_size(i), fill))

    var late_join = endpoints.subscriptions.try_subscribe()
    var late = late_join.take()
    var expected = 0
    var valid = True

    def check(record: ImmSpan[UInt8, _]) {mut}:
        valid = valid and len(record) == record_size(expected)
        for byte in record:
            valid = valid and byte == UInt8(expected)

    assert_false(late.try_consume(check))
    for i in range(97):
        expected = i
        assert_true(early.try_consume(check))
    for i in range(97, 220):
        ticket = i
        expected = i
        assert_true(endpoints.writer.try_write_with(record_size(i), fill))
        assert_true(late.try_consume(check))
        assert_true(early.try_consume(check))
    assert_true(valid)


def test_registration_during_fill[inline_headers: Bool]() raises:
    comptime Ring = _Ring[128, 2, inline_headers]
    var endpoints = Ring.create()
    var subscriptions = endpoints.subscriptions.copy()
    var calls = 0
    var sum = 0

    def read(record: ImmSpan[UInt8, _]) {mut}:
        calls += 1
        for byte in record:
            sum += Int(byte)

    var joined = Optional[Ring.Reader]()
    var observed_during_fill = False

    def fill(record: MutSpan[UInt8, _]) {mut}:
        record.fill(7)
        joined = subscriptions.try_subscribe()
        observed_during_fill = joined.value().try_consume(read)

    assert_true(endpoints.writer.try_write_with(5, fill))
    assert_false(observed_during_fill)
    assert_equal(calls, 0)
    assert_true(joined.value().try_consume(read))
    assert_equal(sum, 35)
    var empty: List[UInt8] = []
    assert_true(endpoints.writer.try_write(Span(empty).as_imm()))
    assert_true(joined.value().try_consume(read))
    assert_equal(calls, 2)
    var bytes: List[UInt8] = [1, 2, 3]
    assert_true(endpoints.writer.try_write(Span(bytes).as_imm()))
    # The subscription and writer can be destroyed before the reader drains.
    _ = endpoints^
    _ = subscriptions^
    assert_true(joined.value().try_consume(read))
    assert_equal(sum, 41)
    assert_false(joined.value().try_consume(read))


def main() raises:
    assert_equal(InlineHeaderSpmcByteRing[66, 2].max_record_size, 29)
    assert_equal(SizeWeightedSpmcByteRing[66, 2].max_record_size, 29)
    test_pin_lifetimes[False]()
    test_pin_lifetimes[True]()
    test_discard_subscription[False]()
    test_discard_subscription[True]()
    test_late_registration[False]()
    test_late_registration[True]()
    test_registration_during_fill[False]()
    test_registration_during_fill[True]()
