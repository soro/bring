"""Check physical slot identity and callback timing for each typed queue."""

from std.ffi import external_call
from std.os import abort
from std.testing import assert_equal, assert_false, assert_true

from bring.queues import (
    MaskedMpmcQueue,
    MpmcStatus,
    RotatingMaskedMpmcQueue,
    SpmcBroadcastQueue,
)
from bring.queues.mpmc import _MaskedQueue
from bring.queues.spsc import _SpscQueue


struct _Record(Defaultable, TrivialRegisterPassable):
    var value: Int
    var address: UInt

    def __init__(out self):
        self.value = -1
        self.address = 0


def _fill(mut record: _Record, expected: UInt):
    if record.value != -1 or record.address != 0:
        abort("fill must see the default value on every lap")
    record.address = external_call["bring_test_address", UInt](
        Pointer(to=record.value)
    )
    if record.address != expected:
        abort("fill received a temporary")
    record.value = 42


def _inspect[o: ImmOrigin](ref[o] record: _Record, expected: UInt):
    var address = external_call["bring_test_address", UInt](
        Pointer(to=record.value)
    )
    if address != expected or record.address != expected or record.value != 42:
        abort("inspect must see the published value at the original slot")


def _unexpected_fill(mut record: _Record):
    abort("writer called fill after a failed reservation")


def _unexpected_read[o: ImmOrigin](ref[o] record: _Record):
    abort("reader exposed an unpublished slot")


def test_spsc[
    two_tier: Bool
](
    mut writer: _SpscQueue[_Record, 2, 2, 1, two_tier].Writer,
    mut reader: _SpscQueue[_Record, 2, 2, 1, two_tier].Reader,
) raises:
    # Start at the second slot to check the offset within the allocation.
    assert_true(writer.try_push(_Record()))
    _ = reader.try_pop().value()
    reader.release()
    var slot = external_call["bring_test_address", UInt](
        writer._owner.ptr()[].slot(1)
    )

    var fills = 0
    var reads = 0

    def fill(mut record: _Record) {imm slot, mut reader, mut fills}:
        fills += 1
        if reader.try_consume_ref(_unexpected_read):
            abort("published a slot before fill returned")
        _fill(record, slot)

    def inspect[
        o: ImmOrigin
    ](ref[o] record: _Record) {imm slot, mut writer, mut reads}:
        reads += 1
        if writer.try_fill_slot(_unexpected_fill):
            abort("released a slot before inspect returned")
        _inspect(record, slot)

    assert_true(writer.try_fill_slot(fill))
    assert_true(writer.try_push(_Record()))
    assert_false(writer.try_fill_slot(_unexpected_fill))
    assert_true(reader.try_consume_ref(inspect))
    _ = reader.try_pop().value()
    reader.release()
    assert_true(writer.try_fill_slot(fill))
    assert_equal(fills, 2)
    assert_equal(reads, 1)


def test_broadcast() raises:
    var queue = SpmcBroadcastQueue[_Record, 2].create()
    var join = queue.subscriptions.try_subscribe()
    var first = join.take()
    join = queue.subscriptions.try_subscribe()
    var second = join.take()
    ref writer = queue.writer
    var slot = external_call["bring_test_address", UInt](
        writer._state.ptr()[].data.slot(0)
    )

    var fills = 0
    var reads = 0

    def fill(mut record: _Record) {imm slot, mut first, mut fills}:
        fills += 1
        if first.try_consume_ref(_unexpected_read):
            abort("published a slot before fill returned")
        _fill(record, slot)

    def inspect[o: ImmOrigin](ref[o] record: _Record) {imm slot, mut reads}:
        reads += 1
        _inspect(record, slot)

    def inspect_last[o: ImmOrigin](ref[o] record: _Record) {mut}:
        if writer.try_fill_slot(_unexpected_fill):
            abort("released the last subscriber's pin during inspect")
        inspect(record)

    assert_true(writer.try_fill_slot(fill))
    assert_true(writer.try_push(_Record()))
    assert_true(first.try_consume_ref(inspect))
    _ = first.try_pop().value()
    assert_false(writer.try_fill_slot(_unexpected_fill))
    assert_true(second.try_consume_ref(inspect_last))
    _ = second.try_pop().value()
    assert_true(writer.try_fill_slot(fill))
    assert_equal(fills, 2)
    assert_equal(reads, 2)


def test_mpmc[
    laps: Int, rotating: Bool
](var queue: _MaskedQueue[_Record, 1, 1, 1, 1, laps, rotating]) raises:
    var writer = queue.writers.pop()
    var reader = queue.readers.pop()
    var slot = external_call["bring_test_address", UInt](
        queue._owner.ptr()[]._slot(0)
    )
    var fills = 0
    var reads = 0

    def fill(mut record: _Record) {imm slot, mut reader, mut fills}:
        fills += 1
        if reader.try_consume_ref(_unexpected_read) != MpmcStatus.UNAVAILABLE:
            abort("claim must remain unpublished during fill")
        _fill(record, slot)

    def inspect[
        o: ImmOrigin
    ](ref[o] record: _Record) {imm slot, mut writer, mut reads}:
        reads += 1
        if writer.try_fill_slot(_unexpected_fill) != MpmcStatus.UNAVAILABLE:
            abort("claim must protect the slot until inspect returns")
        _inspect(record, slot)

    assert_true(writer.try_fill_slot(fill) == MpmcStatus.SUCCESS)
    assert_true(
        writer.try_fill_slot(_unexpected_fill) == MpmcStatus.UNAVAILABLE
    )
    assert_true(reader.try_consume_ref(inspect) == MpmcStatus.SUCCESS)
    comptime if rotating:
        # Rotation and each endpoint's rebind skip the callback.
        assert_true(
            writer.try_fill_slot(_unexpected_fill) == MpmcStatus.CONTENDED
        )
        assert_true(
            reader.try_consume_ref(_unexpected_read) == MpmcStatus.CONTENDED
        )
    assert_true(writer.try_fill_slot(fill) == MpmcStatus.SUCCESS)
    assert_true(reader.try_consume_ref(inspect) == MpmcStatus.SUCCESS)
    assert_equal(fills, 2)
    assert_equal(reads, 2)


def main() raises:
    comptime for two_tier in [False, True]:
        var q = _SpscQueue[_Record, 2, 2, 1, two_tier].create()
        test_spsc[two_tier](q.writer, q.reader)
    test_broadcast()
    test_mpmc(MaskedMpmcQueue[_Record, 1, 1, 1, 1].create())
    test_mpmc(RotatingMaskedMpmcQueue[_Record, 1, 1, 1, 1, 1].create())
