"""Exercise pinning, registration, and ordered broadcast through repeated segment reuse."""

from std.atomic import Atomic
from std.collections import ImmSpan, MutSpan
from std.ffi import external_call
from std.os import abort

from bring.buffers.spmc import (
    InlineHeaderSpmcByteRing,
    SizeWeightedSpmcByteRing,
    _Ring as _ByteRing,
)
from bring.queues.spmc import SpmcBroadcastQueue

comptime _COUNT = 4096
comptime _LATE_START = 64
# Stages of the deterministic handoff among the writer and its readers.
comptime _BORROW_HELD = 1
comptime _REUSE_DENIED = 2
comptime _TAIL_READY = 3
comptime _LATE_READER_JOINED = 4
comptime _REJOINED = 5
comptime _FINISHED = 6


def _wait(p: Pointer[UInt64, _], value: UInt64):
    while Atomic[UInt64].load[ordering=.ACQUIRE](p) < value:
        pass


def _signal[o: MutOrigin](p: Pointer[UInt64, o], value: UInt64):
    Atomic[UInt64].store[ordering=.RELEASE](p, value)


def _size(sequence: Int) -> Int:
    # In the first lap, eight 28-byte payloads plus headers exactly fill a
    # 256-byte segment. Later lengths put frame boundaries at varying offsets.
    return 28 if sequence < 32 else 2 + (sequence * 17) % 239


trait _Broadcast:
    comptime Writer: Movable & Deinitable
    comptime Reader: Movable & Deinitable
    comptime Subscriptions: Copyable & Deinitable

    @staticmethod
    def publish(mut writer: Self.Writer, sequence: Int) -> Bool:
        ...

    @staticmethod
    def read(mut reader: Self.Reader, before_check: Some[def()]) -> Int:
        ...

    @staticmethod
    def subscribe(handle: Self.Subscriptions) -> Optional[Self.Reader]:
        ...

    @staticmethod
    def unsubscribe(var reader: Self.Reader):
        ...


struct _Items(_Broadcast):
    comptime Queue = SpmcBroadcastQueue[UInt64, 32, 4, 2]
    comptime Writer = Self.Queue.Writer
    comptime Reader = Self.Queue.Reader
    comptime Subscriptions = Self.Queue.Subscriptions

    @staticmethod
    def publish(mut writer: Self.Writer, sequence: Int) -> Bool:
        return writer.try_push(UInt64(sequence))

    @staticmethod
    def read(mut reader: Self.Reader, before_check: Some[def()]) -> Int:
        var sequence = -1

        def check(item: UInt64) {imm before_check, mut sequence}:
            before_check()
            sequence = Int(item)

        _ = reader.try_consume(check)
        return sequence

    @staticmethod
    def subscribe(handle: Self.Subscriptions) -> Optional[Self.Reader]:
        return handle.try_subscribe()

    @staticmethod
    def unsubscribe(var reader: Self.Reader):
        reader^.unsubscribe()


struct _Records[inline_headers: Bool](_Broadcast):
    comptime Ring = _ByteRing[1024, 4, Self.inline_headers]
    comptime Writer = Self.Ring.Writer
    comptime Reader = Self.Ring.Reader
    comptime Subscriptions = Self.Ring.Subscriptions

    @staticmethod
    def publish(mut writer: Self.Writer, sequence: Int) -> Bool:
        def fill(payload: MutSpan[UInt8, _]) {imm sequence}:
            payload[0] = UInt8(sequence)
            payload[1] = UInt8(sequence >> 8)
            for i in range(2, len(payload)):
                payload[i] = UInt8(sequence + i)

        return writer.try_write_with(_size(sequence), fill)

    @staticmethod
    def read(mut reader: Self.Reader, before_check: Some[def()]) -> Int:
        var sequence = -1

        def check(payload: ImmSpan[UInt8, _]) {imm before_check, mut sequence}:
            before_check()
            if len(payload) < 2:
                abort("truncated broadcast record")
            sequence = Int(payload[0]) | (Int(payload[1]) << 8)
            if len(payload) != _size(sequence):
                abort("broadcast record length changed")
            for i in range(2, len(payload)):
                if payload[i] != UInt8(sequence + i):
                    abort("broadcast payload changed")

        _ = reader.try_consume(check)
        return sequence

    @staticmethod
    def subscribe(handle: Self.Subscriptions) -> Optional[Self.Reader]:
        return handle.try_subscribe()

    @staticmethod
    def unsubscribe(var reader: Self.Reader):
        reader^.unsubscribe()


@fieldwise_init
struct _Run[Ops: _Broadcast](Movable):
    # Each endpoint belongs to exactly one worker until the pthreads join.
    var writer: Self.Ops.Writer
    var fast: Self.Ops.Reader
    var slow: Self.Ops.Reader
    var subscriptions: Self.Ops.Subscriptions
    var phase: UInt64
    var fast_moved: UInt64
    # Both writer markers are exclusive positions, like the queue's tail.
    var started: UInt64
    var completed: UInt64


def _no_wait():
    pass


def _require(observed: Int, expected: Int):
    if observed != expected:
        abort("broadcast subscriber missed or repeated an item")


def _write[Ops: _Broadcast](p: Pointer[_Run[Ops], MutUntrackedOrigin]):
    var phase = Pointer(to=p[].phase)
    for sequence in range(_COUNT):
        if sequence == 1:
            _wait(phase, _BORROW_HELD)
        elif sequence == 32:
            # Only the reader suspended inside its first callback still pins
            # segment zero. Reusing it would overwrite the borrowed item.
            _wait(Pointer(to=p[].fast_moved), 1)
            if Ops.publish(p[].writer, sequence):
                abort("producer recycled a borrowed segment")
            _signal(phase, _REUSE_DENIED)
        elif sequence == _LATE_START:
            _signal(phase, _TAIL_READY)
            _wait(phase, _LATE_READER_JOINED)
        elif sequence == 128:
            _wait(phase, _REJOINED)
        _signal(Pointer(to=p[].started), UInt64(sequence + 1))
        while not Ops.publish(p[].writer, sequence):
            pass
        _signal(Pointer(to=p[].completed), UInt64(sequence + 1))
    _signal(phase, _FINISHED)


def _next[
    Ops: _Broadcast
](mut reader: Ops.Reader, before_check: Some[def()]) -> Int:
    while True:
        var observed = Ops.read(reader, before_check)
        if observed >= 0:
            return observed


def _read_range[Ops: _Broadcast](mut reader: Ops.Reader, start: Int, end: Int):
    for expected in range(start, end):
        _require(_next[Ops](reader, _no_wait), expected)


def _join_late[Ops: _Broadcast](p: Pointer[_Run[Ops], MutUntrackedOrigin]):
    var phase = Pointer(to=p[].phase)
    _wait(phase, _TAIL_READY)
    # The producer is stopped at a known tail for the first late join.
    var subscription = Ops.subscribe(p[].subscriptions)
    while not subscription:
        subscription = Ops.subscribe(p[].subscriptions)
    _signal(phase, _LATE_READER_JOINED)
    _read_range[Ops](subscription.value(), _LATE_START, _LATE_START + 2)
    Ops.unsubscribe(subscription.take())

    # From here, race registration and destruction with publication. Each
    # registration can skip history but must deliver a consecutive suffix.
    var minimum = _LATE_START + 2
    var first_join = True
    while Atomic[UInt64].load[ordering=.ACQUIRE](phase) < _FINISHED:
        var earliest = Int(
            Atomic[UInt64].load[ordering=.ACQUIRE](Pointer(to=p[].completed))
        )
        var transient = Ops.subscribe(p[].subscriptions)
        if not transient:
            continue
        # An in-flight publish may have advanced the tail before it returns.
        var latest = Int(
            Atomic[UInt64].load[ordering=.ACQUIRE](Pointer(to=p[].started))
        )
        if first_join:
            _signal(phase, _REJOINED)
            first_join = False
        var delivered = 0
        while delivered < 3:
            var observed = Ops.read(transient.value(), _no_wait)
            if observed < 0:
                if Atomic[UInt64].load[ordering=.ACQUIRE](phase) == _FINISHED:
                    break
                continue
            if observed < minimum or observed >= _COUNT:
                abort("registration returned stale or uncommitted data")
            if delivered:
                _require(observed, minimum)
            elif observed < earliest or observed > latest:
                abort("first record outside the tail range observed at registration")
            minimum = observed + 1
            delivered += 1


def _worker[
    Ops: _Broadcast
](p: Pointer[_Run[Ops], MutUntrackedOrigin], index: UInt) abi("C"):
    if index == 0:
        _write[Ops](p)
    elif index == 1:
        _read_range[Ops](p[].fast, 0, 9)
        _signal(Pointer(to=p[].fast_moved), 1)
        _read_range[Ops](p[].fast, 9, _COUNT)
    elif index == 2:
        var phase = Pointer(to=p[].phase)

        def hold() {imm phase}:
            _signal(phase, _BORROW_HELD)
            _wait(phase, _REUSE_DENIED)

        _require(_next[Ops](p[].slow, hold), 0)
        _read_range[Ops](p[].slow, 1, _COUNT)
    else:
        _join_late[Ops](p)


def _run[
    Ops: _Broadcast
](var writer: Ops.Writer, var subscriptions: Ops.Subscriptions):
    var fast = Ops.subscribe(subscriptions)
    var slow = Ops.subscribe(subscriptions)
    if not fast or not slow:
        abort("registration on a stationary ring failed")
    var context = _Run[Ops](
        writer^, fast.take(), slow.take(), subscriptions^, 0, 0, 0, 0
    )
    external_call["bring_test_run_group", NoneType](
        UInt(4), _worker[Ops], Pointer(to=context)
    )


@fieldwise_init
struct _JoinPair[Ops: _Broadcast](Movable):
    var handles: Array[Self.Ops.Subscriptions, 2]
    var readers: Array[Optional[Self.Ops.Reader], 2]
    var ready: UInt64


def _join_worker[
    Ops: _Broadcast
](p: Pointer[_JoinPair[Ops], MutUntrackedOrigin], index: UInt) abi("C"):
    # Each worker owns one handle and its result. The gate puts both first
    # attempts at the same stationary tail. A losing CAS may require a retry.
    var ready = Pointer(to=p[].ready)
    _ = Atomic[UInt64].fetch_add[ordering=.ACQUIRE_RELEASE](ready, 1)
    _wait(ready, 2)
    for _ in range(1024):
        var joined = Ops.subscribe(p[].handles[Int(index)])
        if joined:
            p[].readers[Int(index)] = joined^
            return
    abort("subscriber could not join the stationary broadcast")


def _race_registration[
    Ops: _Broadcast
](var writer: Ops.Writer, var subscriptions: Ops.Subscriptions):
    var handles: Array[Ops.Subscriptions, 2] = [
        subscriptions.copy(), subscriptions^
    ]
    var readers: Array[Optional[Ops.Reader], 2] = [None, None]
    var pair = _JoinPair[Ops](handles^, readers^, 0)
    external_call["bring_test_run_group", NoneType](
        UInt(2), _join_worker[Ops], Pointer(to=pair)
    )

    # All three layouts fit eight of the initial records per segment.
    # Neither reader crosses that segment before we release its subscription.
    for sequence in range(32):
        if not Ops.publish(writer, sequence):
            abort("producer stopped before filling the first lap")
    for index in range(2):
        _require(Ops.read(pair.readers[index].value(), _no_wait), 0)
    if Ops.publish(writer, 32):
        abort("producer reused a segment with two subscribers")
    Ops.unsubscribe(pair.readers[0].take())
    if Ops.publish(writer, 32):
        abort("releasing one subscription dropped the other subscriber's pin")
    _require(Ops.read(pair.readers[1].value(), _no_wait), 1)
    Ops.unsubscribe(pair.readers[1].take())
    if not Ops.publish(writer, 32):
        abort("released subscriptions still block segment reuse")


def main():
    comptime Packed = SizeWeightedSpmcByteRing[1024, 4]
    comptime Inline = InlineHeaderSpmcByteRing[1024, 4]
    for _ in range(16):
        _Items.Queue.create().split(_race_registration[_Items])
        Packed.create().split(_race_registration[_Records[False]])
        Inline.create().split(_race_registration[_Records[True]])
    _Items.Queue.create().split(_run[_Items])
    Packed.create().split(_run[_Records[False]])
    Inline.create().split(_run[_Records[True]])
