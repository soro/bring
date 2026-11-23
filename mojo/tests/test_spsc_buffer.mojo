from bring.buffers.spsc import (
    CachedRecordBankedSpscByteRing,
    _RecordBankedSpscByteRing,
)
from std.collections import ImmSpan, MutSpan, Span
from std.testing import assert_equal, assert_false, assert_true


def test_segment_reuse[cached: Bool]() raises:
    comptime Ring = _RecordBankedSpscByteRing[48, 2, 1, 2, cached]
    var endpoints = Ring.create()
    ref writer = endpoints.writer
    ref reader = endpoints.reader
    var count = 0
    var payload = List[UInt8]()

    def inspect(record: ImmSpan[UInt8, _]) {mut}:
        count += 1
        for byte in record:
            payload.append(byte)

    var fills = 0

    def paint(record: MutSpan[UInt8, _]) {mut}:
        fills += 1
        record.fill(12)

    assert_false(reader.try_consume(inspect))
    assert_false(writer.try_write_with(-1, paint))
    assert_false(writer.try_write_with(21, paint))
    assert_equal(fills, 0)
    assert_true(writer.try_write_with(0, paint))
    assert_true(reader.try_consume(inspect))
    assert_equal(count, 1)
    assert_equal(len(payload), 0)

    var input: List[UInt8] = [3, 5, 7]
    assert_true(writer.try_write(Span(input).as_imm()))
    assert_true(writer.try_write_with(9, paint))
    assert_true(writer.try_write_with(20, paint))
    # The first two records after the empty one end at the exact segment limit.
    assert_false(writer.try_write_with(1, paint))
    assert_true(reader.try_consume(inspect))
    assert_true(reader.try_consume(inspect))
    assert_false(writer.try_write_with(1, paint))
    assert_true(reader.try_consume(inspect))
    assert_equal(payload[0], UInt8(3))
    assert_equal(payload[1], UInt8(5))
    assert_equal(payload[2], UInt8(7))
    assert_equal(len(payload), 32)
    assert_equal(fills, 3)
    for i in range(3, 32):
        assert_equal(payload[i], UInt8(12))

    for i in range(96):
        var value = UInt8(i)

        def write(record: MutSpan[UInt8, _]) {imm}:
            record.fill(value)

        assert_true(writer.try_write_with(i % 17, write))
        var before = len(payload)
        assert_true(reader.try_consume(inspect))
        assert_equal(len(payload) - before, i % 17)
        for j in range(before, len(payload)):
            assert_equal(payload[j], value)
    assert_false(reader.try_consume(inspect))


def test_record_banks[cached: Bool]() raises:
    comptime Ring = _RecordBankedSpscByteRing[2048, 2, 8, 8, cached]
    var endpoints = Ring.create()
    # At eight records per bank the reader skips two complete bank rotations.
    for ticket in range(144):
        var value = UInt8(ticket)

        def fill(record: MutSpan[UInt8, _]) {imm}:
            record[0] = value

        assert_true(endpoints.writer.try_write_with(1, fill))
    for ticket in range(144):
        var byte: UInt8 = 0

        def read(record: ImmSpan[UInt8, _]) {mut}:
            byte = record[0]

        assert_true(endpoints.reader.try_consume(read))
        assert_equal(byte, UInt8(ticket))


def test_move_active_endpoints() raises:
    comptime Ring = CachedRecordBankedSpscByteRing[32, 2, 1, 2]
    var pair = Ring.create()
    var input = List[UInt8](length=12, fill=7)
    var value: UInt8 = 0

    def inspect(record: ImmSpan[UInt8, _]) {mut value}:
        value = record[0]

    # Move both roles while they cache the second physical segment. A later
    # write wraps to segment zero and must install new bases in the moved roles.
    assert_true(pair.writer.try_write(Span(input).as_imm()))
    assert_true(pair.reader.try_consume(inspect))
    assert_true(pair.writer.try_write(Span(input).as_imm()))
    assert_true(pair.reader.try_consume(inspect))
    var moved = pair^
    input[0] = 31
    assert_true(moved.writer.try_write(Span(input).as_imm()))
    assert_true(moved.reader.try_consume(inspect))
    assert_equal(value, UInt8(31))


def main() raises:
    comptime for cached in [False, True]:
        test_segment_reuse[cached]()
        test_record_banks[cached]()
    test_move_active_endpoints()
