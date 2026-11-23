from std.ffi import external_call
from std.os import abort
from std.testing import assert_equal, assert_false, assert_true

from bring.queues.mpmc import MaskedMpmcQueue, MpmcStatus, RotatingMaskedMpmcQueue
from bring.queues.mpmc import _MaskedQueue


comptime _ITEMS_PER_WRITER = 4096
comptime _Queue[rotating: Bool] = _MaskedQueue[UInt64, 32, 2, 2, 4, 2 if rotating else 0, rotating]


struct _Worker[rotating: Bool](Movable):
    comptime Queue = _Queue[Self.rotating]
    var writer: Optional[Self.Queue.Writer]
    var reader: Optional[Self.Queue.Reader]
    var received: List[UInt64]

    def __init__(out self, *, var writer: Self.Queue.Writer):
        self.writer = Optional(writer^)
        self.reader = None
        self.received = []

    def __init__(out self, *, var reader: Self.Queue.Reader):
        self.writer = None
        self.reader = Optional(reader^)
        self.received = []


def _run[rotating: Bool](
    base: Pointer[_Worker[rotating], MutUntrackedOrigin], index: UInt
) abi("C"):
    # POSIX starts one worker per list element and joins all before returning.
    ref worker = base.unsafe_offset(Int(index))[]
    if index < 2:
        ref writer = worker.writer.value()
        for i in range(_ITEMS_PER_WRITER):
            var value = UInt64(Int(index) * _ITEMS_PER_WRITER + i)
            while True:
                var status = writer.try_push(value)
                if status == MpmcStatus.SUCCESS:
                    break
                if status == MpmcStatus.EXHAUSTED:
                    abort("unexpected MPMC exhaustion")
    else:
        ref reader = worker.reader.value()
        while len(worker.received) < _ITEMS_PER_WRITER:
            var item = reader.try_pop()
            if item:
                worker.received.append(item.value())


def _test[rotating: Bool](var q: _Queue[rotating]) raises:
    comptime Worker = _Worker[rotating]
    var workers = List[Worker]()
    for _ in range(2):
        workers.append(Worker(writer=q.writers.pop()))
    for _ in range(2):
        workers.append(Worker(reader=q.readers.pop()))
    external_call["bring_test_run_group", NoneType](
        UInt(len(workers)), _run[rotating], workers.unsafe_ptr()
    )

    # Compare complete reader histories after join so the test adds no shared
    # counter or lock to the queue operations.
    var seen = List[Bool](length=2 * _ITEMS_PER_WRITER, fill=False)
    for r in range(2, 4):
        var previous: List[Int] = [-1, -1]
        assert_equal(len(workers[r].received), _ITEMS_PER_WRITER)
        for value in workers[r].received:
            assert_true(value < UInt64(len(seen)))
            var id = Int(value)
            assert_false(seen[id])
            seen[id] = True
            var producer = id // _ITEMS_PER_WRITER
            assert_true(id > previous[producer])
            previous[producer] = id
    for present in seen:
        assert_true(present)


def main() raises:
    _test[False](MaskedMpmcQueue[UInt64, 32, 2, 2, 4].create())
    # A rotating epoch lasts 64 tickets, exercising 127 handoffs per run.
    _test[True](RotatingMaskedMpmcQueue[UInt64, 32, 2, 2, 4, 2].create())
