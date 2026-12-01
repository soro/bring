"""Exercise Bring's public imports from an installed package."""

from std.collections import ImmSpan, Span
from std.testing import assert_equal, assert_true

from bring.buffers import (
    CachedRecordBankedSpscByteRing,
    InlineHeaderSpmcByteRing,
    RecordBankedSpscByteRing,
    SizeWeightedSpmcByteRing,
    SpmcBroadcastByteRing,
    SpscByteRing,
)
from bring.queues import (
    BankedSpscQueue,
    ManualResetMpmcQueue,
    MaskedMpmcQueue,
    MpmcQueue,
    MpmcStatus,
    RotatingMaskedMpmcQueue,
    SpmcBroadcastQueue,
    SpscQueue,
    SpscReader,
    SpscWriter,
    TwoTierSpscQueue,
)


def test_queues() raises:
    var banked = BankedSpscQueue[Int, capacity=64].create()
    assert_true(banked.writer.try_push(11))
    assert_equal(banked.reader.try_pop().value(), 11)

    comptime Spsc = SpscQueue[Int, capacity=64, segments=2, block=4]
    comptime assert Spsc == TwoTierSpscQueue[Int, capacity=64, segments=2, block=4]
    comptime assert Spsc.Writer == SpscWriter[Int, capacity=64, block=4]
    comptime assert Spsc.Reader == SpscReader[Int, capacity=64, segments=2, block=4]
    var two_tier = Spsc.create()
    assert_true(two_tier.writer.try_push(12))
    assert_equal(two_tier.reader.try_pop().value(), 12)

    var broadcast = SpmcBroadcastQueue[Int, capacity=64].create()
    var joined = broadcast.subscriptions.try_subscribe()
    var reader = joined.take()
    assert_true(broadcast.writer.try_push(13))
    assert_equal(reader.try_pop().value(), 13)

    comptime Manual = ManualResetMpmcQueue[Int, capacity=64, writers=2, readers=2]
    comptime assert Manual == MaskedMpmcQueue[Int, capacity=64, writers=2, readers=2]
    var masked = Manual.create()
    assert_true(masked.writers[0].try_push(14) == MpmcStatus.SUCCESS)
    assert_equal(masked.readers[1].try_pop().value(), 14)
    assert_true(masked.try_reset_quiescent())

    comptime Mpmc = MpmcQueue[Int, capacity=64, writers=2, readers=2, block=8, epoch_laps=2]
    comptime assert Mpmc == RotatingMaskedMpmcQueue[
        Int, capacity=64, writers=2, readers=2, block=8, epoch_laps=2
    ]
    var rotating = Mpmc.create()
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

    comptime Spsc = SpscByteRing[capacity=256, segments=2]
    comptime assert Spsc == CachedRecordBankedSpscByteRing[capacity=256, segments=2]
    comptime assert SpscByteRing[capacity=256, segments=2, records_per_bank=4, banks=2] == (
        CachedRecordBankedSpscByteRing[capacity=256, segments=2, records_per_bank=4, banks=2]
    )
    var cached = Spsc.create()
    assert_true(cached.writer.try_write(bytes))
    assert_true(cached.reader.try_consume(check))

    var weighted = SizeWeightedSpmcByteRing[capacity=256, segments=2].create()
    var weighted_join = weighted.subscriptions.try_subscribe()
    var weighted_reader = weighted_join.take()
    assert_true(weighted.writer.try_write(bytes))
    assert_true(weighted_reader.try_consume(check))

    comptime Broadcast = SpmcBroadcastByteRing[capacity=256, segments=2]
    comptime assert Broadcast == InlineHeaderSpmcByteRing[capacity=256, segments=2]
    var inline_ring = Broadcast.create()
    var inline_join = inline_ring.subscriptions.try_subscribe()
    var inline_reader = inline_join.take()
    assert_true(inline_ring.writer.try_write(bytes))
    assert_true(inline_reader.try_consume(check))
    assert_equal(matches, 4)


def main() raises:
    test_queues()
    test_buffers()
