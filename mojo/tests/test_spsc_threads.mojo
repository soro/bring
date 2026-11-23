"""Publish and reclaim repeatedly with a producer and a consumer on separate CPU threads."""

from std.collections import ImmSpan, MutSpan, Span
from std.ffi import external_call
from std.os import abort

from bring.buffers.spsc import (
    CachedRecordBankedSpscByteRing,
    RecordBankedSpscByteRing,
)
from bring.queues.spsc import BankedSpscQueue, SpscBatch, TwoTierSpscQueue

from bring.queues.spsc import _SpscQueue
from bring.buffers.spsc import _RecordBankedSpscByteRing

comptime Queue[two_tier: Bool] = _SpscQueue[UInt64, 32, 4, 2, two_tier]
comptime Records[cached: Bool] = _RecordBankedSpscByteRing[512, 4, 2, 4, cached]
comptime count = 20_000


def write_items[
    two_tier: Bool
](p: Pointer[Queue[two_tier].Writer, MutUntrackedOrigin]) abi("C"):
    var next = 0
    while next < count:

        def fill[o: MutOrigin](mut batch: SpscBatch[UInt64, o]) {imm next}:
            for i in range(min(3, batch.remaining(), count - next)):
                _ = batch.push(UInt64(next + i))

        next += p[].produce_up_to(8, fill)

    # Thirteen-item source spans straddle eight-slot segments and the physical
    # end of the ring. Retry only the suffix left by a partial publication.
    var values: Array[UInt64, 13] = {fill = 0}
    while next < 2 * count:
        var size = min(len(values), 2 * count - next)
        for i in range(size):
            values[i] = UInt64(next + i)
        var written = 0
        while written < size:
            var accepted = p[].write_batch(Span(values)[written:size])
            if accepted < 0 or accepted > size - written:
                abort("typed SPSC reported an invalid batch write count")
            written += accepted
        next += size


def read_items[
    two_tier: Bool
](p: Pointer[Queue[two_tier].Reader, MutUntrackedOrigin]) abi("C"):
    var expected = 0
    while expected < count:

        def check(item: UInt64) {imm expected}:
            if item != UInt64(expected):
                abort("typed SPSC returned an item out of sequence")

        if p[].try_consume(check):
            expected += 1

    def check_batch(items: ImmSpan[UInt64, _]) {mut expected}:
        for item in items:
            if item != UInt64(expected):
                abort("typed SPSC returned a batch out of sequence")
            expected += 1

    # A nineteen-item borrow can reclaim multiple segments in one call.
    while expected < 2 * count:
        var start = expected
        var maximum = min(19, 2 * count - start)
        var consumed = p[].consume_batch(maximum, check_batch)
        if consumed != expected - start or consumed > maximum:
            abort("typed SPSC read count disagrees with its borrowed span")


def write_records[
    cached: Bool
](p: Pointer[Records[cached].Writer, MutUntrackedOrigin]) abi("C"):
    var next = 0
    while next < count:

        def fill(payload: MutSpan[UInt8, _]) {imm next}:
            payload.fill(UInt8(next))

        if p[].try_write_with(next % 48, fill):
            next += 1


def read_records[
    cached: Bool
](p: Pointer[Records[cached].Reader, MutUntrackedOrigin]) abi("C"):
    var expected = 0
    while expected < count:

        def check(payload: ImmSpan[UInt8, _]) {imm expected}:
            if len(payload) != expected % 48:
                abort("record length changed")
            for byte in payload:
                if byte != UInt8(expected):
                    abort("record payload changed")

        if p[].try_consume(check):
            expected += 1


def run_items[
    two_tier: Bool
](var writer: Queue[two_tier].Writer, var reader: Queue[two_tier].Reader):
    external_call["bring_test_run_workers", NoneType](
        write_items[two_tier],
        Pointer(to=writer),
        read_items[two_tier],
        Pointer(to=reader),
    )


def run_records[
    cached: Bool
](var writer: Records[cached].Writer, var reader: Records[cached].Reader):
    external_call["bring_test_run_workers", NoneType](
        write_records[cached],
        Pointer(to=writer),
        read_records[cached],
        Pointer(to=reader),
    )


def main():
    BankedSpscQueue[UInt64, 32, 4, 2].create().split(run_items[False])
    TwoTierSpscQueue[UInt64, 32, 4, 2].create().split(run_items[True])
    RecordBankedSpscByteRing[512, 4, 2, 4].create().split(run_records[False])
    CachedRecordBankedSpscByteRing[512, 4, 2, 4].create().split(
        run_records[True]
    )
