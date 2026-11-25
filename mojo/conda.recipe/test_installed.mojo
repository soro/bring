"""Exercise Bring's public imports from an installed package."""

from std.collections import ImmSpan, Span
from std.testing import assert_equal, assert_true

from bring.buffers import (
    CachedRecordBankedSpscByteRing,
    InlineHeaderSpmcByteRing,
    RecordBankedSpscByteRing,
    SizeWeightedSpmcByteRing,
)
from bring.queues import (
    BankedSpscQueue,
    MaskedMpmcQueue,
    MpmcStatus,
    RotatingMaskedMpmcQueue,
    SpmcBroadcastQueue,
    TwoTierSpscQueue,
)


def test_queues() raises:
    var banked = BankedSpscQueue[Int, capacity=64].create()
    assert_true(banked.writer.try_push(11))
    assert_equal(banked.reader.try_pop().value(), 11)

    var two_tier = TwoTierSpscQueue[Int, capacity=64].create()
    assert_true(two_tier.writer.try_push(12))
    assert_equal(two_tier.reader.try_pop().value(), 12)

    var broadcast = SpmcBroadcastQueue[Int, capacity=64].create()
    var joined = broadcast.subscriptions.try_subscribe()
    var reader = joined.take()
    assert_true(broadcast.writer.try_push(13))
    assert_equal(reader.try_pop().value(), 13)

    var masked = MaskedMpmcQueue[Int, capacity=64, writers=2, readers=2].create()
    assert_true(masked.writers[0].try_push(14) == MpmcStatus.SUCCESS)
    assert_equal(masked.readers[1].try_pop().value(), 14)

    var rotating = RotatingMaskedMpmcQueue[Int, capacity=64, writers=2, readers=2].create()
    assert_true(rotating.writers[0].try_push(15) == MpmcStatus.SUCCESS)
    assert_equal(rotating.readers[1].try_pop().value(), 15)


def test_buffers() raises:
    var payload: Array[UInt8, 2] = [17, 23]
    var bytes = Span(payload).as_imm()
    var matches = 0

    def check(record: ImmSpan[UInt8, _]) {mut matches}:
        if len(record) == 2 and record[0] == 17 and record[1] == 23:
            matches += 1

    var banked = RecordBankedSpscByteRing[capacity=256, segments=2].create()
    assert_true(banked.writer.try_write(bytes))
    assert_true(banked.reader.try_consume(check))

    var cached = CachedRecordBankedSpscByteRing[capacity=256, segments=2].create()
    assert_true(cached.writer.try_write(bytes))
    assert_true(cached.reader.try_consume(check))

    var weighted = SizeWeightedSpmcByteRing[capacity=256, segments=2].create()
    var weighted_join = weighted.subscriptions.try_subscribe()
    var weighted_reader = weighted_join.take()
    assert_true(weighted.writer.try_write(bytes))
    assert_true(weighted_reader.try_consume(check))

    var inline_ring = InlineHeaderSpmcByteRing[capacity=256, segments=2].create()
    var inline_join = inline_ring.subscriptions.try_subscribe()
    var inline_reader = inline_join.take()
    assert_true(inline_ring.writer.try_write(bytes))
    assert_true(inline_reader.try_consume(check))
    assert_equal(matches, 4)


def main() raises:
    test_queues()
    test_buffers()
