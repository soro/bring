# Bring for Mojo

Bring for Mojo 1.2.0 provides nine bounded queues and byte buffers. Choose by
who needs to receive each item and whether its size is known at compile time.

| Delivery | Fixed-size values (`bring.queues`) | Variable-length records (`bring.buffers`) |
| --- | --- | --- |
| One producer and one consumer | `BankedSpscQueue`, `TwoTierSpscQueue` | `RecordBankedSpscByteRing`, `CachedRecordBankedSpscByteRing` |
| One producer and every current subscriber | `SpmcBroadcastQueue` | `SizeWeightedSpmcByteRing`, `InlineHeaderSpmcByteRing` |
| Multiple producers and one consumer per item | `MaskedMpmcQueue`, `RotatingMaskedMpmcQueue` | |

Each factory's `create()` returns the endpoints that participate in that
protocol. A writer or reader can move between workers while idle and keeps
the storage alive. Its active callback borrows the endpoint until it returns.
The caller chooses when to retry an unsuccessful operation.

## One producer and one consumer

Use `.writer` and `.reader` locally, or call `endpoints^.split(run)` to
transfer both endpoints to a function that assigns them to workers.
`BankedSpscQueue` publishes into a cache line selected by the item position.
`TwoTierSpscQueue` publishes an exact position after every write and a coarse
position when a write crosses a block boundary. A reader checks the coarse
position first on refill. Both offer the same placement and batch operations.

## Construct values directly in the queue

```mojo
from bring.queues import BankedSpscQueue, WriteBatch
from std.testing import assert_equal, assert_true

def main() raises:
    var q = BankedSpscQueue[UInt64, 1024].create()
    assert_true(q.writer.try_emplace(lambda () -> UInt64: 42))

    def fill[o: MutOrigin](mut batch: WriteBatch[UInt64, o]):
        _ = batch.push(43)
        _ = batch.try_emplace(lambda () -> UInt64: 44)

    assert_equal(q.writer.produce_up_to(32, fill), 2)
    for expected in range(42, 45):
        assert_equal(q.reader.try_pop().value(), UInt64(expected))
```

`try_emplace` invokes its non-raising factory only when a slot is writable.
The factory constructs the value at the address from which the reader will
consume it. Use `try_push` for an existing value or `try_consume` to borrow
the published item during a callback. Payloads must support trivial copying
and destruction. For use across threads, choose values whose contents can be
transferred safely. A pointer field still needs its own lifetime and
synchronization protocol.

`produce_up_to` offers at most the requested count and stops at the physical
ring end. It publishes the initialized prefix when the callback returns.
A synchronous foreign function can write into `batch.unsafe_spare_ptr()`
up to `batch.remaining()` items. After the call has finished, use
`batch.unsafe_advance(n)` for exactly the number of valid elements it wrote.
A zero prefix publishes nothing. An asynchronous device operation requires
separate ownership of its in-flight memory.

## Fill a variable-length record

```mojo
from bring.buffers import RecordBankedSpscByteRing
from std.collections import ImmSpan, MutSpan
from std.testing import assert_equal, assert_true

def main() raises:
    var ring = RecordBankedSpscByteRing[4096, 4].create()
    def fill(record: MutSpan[UInt8, _]):
        record.fill(7)

    var total = 0
    def read(record: ImmSpan[UInt8, _]) {mut total}:
        for byte in record:
            total += Int(byte)

    assert_true(ring.writer.try_write_with(16, fill))
    assert_true(ring.reader.try_consume(read))
    assert_equal(total, 112)
```

The writer checks space before lending the final payload to the callback.
The arena is initialized once. Reused storage can contain bytes from an
earlier lap, so write the entire intended payload. Both callbacks receive
spans scoped to the call. Zero-length records are valid. A record, including
its four-byte length, must fit in one segment.

The two SPSC byte factories use the same packed format and select a publication
bank by record count. `RecordBankedSpscByteRing` computes segment addresses
from its position. `CachedRecordBankedSpscByteRing` saves the two base
pointers in each endpoint and updates them on segment changes.

## Broadcast to subscribers

`create()` returns one writer and a copyable `subscriptions` handle. Each
successful `try_subscribe()` returns a move-only reader at a committed tail
observed during registration. A publication concurrent with registration can
fall on either side of that tail. Registration may return an empty optional
during contention. The subscription handle itself holds no pin.

```mojo
from bring.queues import SpmcBroadcastQueue
from std.testing import assert_equal, assert_true

def main() raises:
    var q = SpmcBroadcastQueue[UInt64, 1024].create()
    var first_join = q.subscriptions.try_subscribe()
    var first = first_join.take()
    assert_true(q.writer.try_push(10))

    var second_join = q.subscriptions.try_subscribe()
    var second = second_join.take()
    assert_true(q.writer.try_emplace(lambda () -> UInt64: 11))

    assert_equal(first.try_pop().value(), UInt64(10))
    assert_equal(first.try_pop().value(), UInt64(11))
    assert_equal(second.try_pop().value(), UInt64(11))
    second^.unsubscribe()
```

The example subscribes with an idle writer. In concurrent code check the
optional before `take()`. Each reader pins its segment. The writer can fill
other segments until it needs that segment again. A reader transfers its pin
when it advances and releases its final pin on destruction. To release the
pin at a particular point, call `reader^.unsubscribe()`. This consumes the
reader and unblocks reuse as soon as the other readers have left the segment.
A reader kept inside an optional can also be released by assigning `None`.

The typed queue uses exact and coarse publication plus the same in-place
factory and partial-batch API as the typed SPSC queues. A broadcast batch
ends at the current segment boundary so the pin covers the entire borrow.
Readers can drain published items after the writer exits. An empty poll carries
no end-of-stream signal. Broadcast readers can
borrow the same item simultaneously, so the payload and anything reachable
through it must support concurrent immutable access.

The two byte buffers use the same subscription API and scoped
`try_write_with` and `try_consume` callbacks as the SPSC buffer example.
`SizeWeightedSpmcByteRing` packs frames and advances through its publication
banks faster for large frames. One acquired end can cover several records.
`InlineHeaderSpmcByteRing` publishes each frame through its own aligned
length word and clears the following header first. Both permit a zero-length
payload and cap the payload at `Ring.max_record_size`.

## Share work among consumers

Both MPMC factories take the payload type, capacity and fixed producer and
consumer counts. Each producer and consumer claims tickets in FIFO order.
A successful read delivers an item to exactly one consumer. Operations on
different workers can finish out of claim order. Each endpoint publishes its
own completion bits, so a peer that acquires a contiguous run of ready bits
can cache permission for the rest of that run. A paused producer can hold
up the head, and a paused reader can hold up slot reuse.

```mojo
from bring.queues import MaskedMpmcQueue, MpmcStatus
from std.testing import assert_equal, assert_true

def main() raises:
    var q = MaskedMpmcQueue[UInt64, 1024, 2, 2].create()
    var writer = q.writers.pop()
    var reader = q.readers.pop()
    assert_true(writer.try_emplace(lambda () -> UInt64: 42) == MpmcStatus.SUCCESS)
    assert_equal(reader.try_pop().value(), UInt64(42))

    q.writers.append(writer^)
    q.readers.append(reader^)
    assert_true(q.try_reset_quiescent())
```

Move one endpoint to each worker. `try_push`, `try_emplace` and `try_consume`
return `MpmcStatus`. `SUCCESS` completes the operation. `UNAVAILABLE` means
the required slot or epoch is not ready. `CONTENDED` asks the caller to retry
after a lost race or an epoch handoff. A factory runs only after a successful
claim and must be non-raising. A consume callback keeps its slot until return.
Use `try_pop()` for an optional value when the retry reason is unimportant.

`MaskedMpmcQueue` reports `EXHAUSTED` at its ticket limit. To reset it, drain
the queue, synchronize with every worker, return every endpoint, and call
`try_reset_quiescent()`. `RotatingMaskedMpmcQueue` automatically hands off
to fresh cursors after every slot in the final lap has been released. A dormant
endpoint keeps its old cursor pair reserved until it adopts the current pair.
The optional last parameter `epoch_laps` selects a shorter interval for
exercising handoffs. Its default uses the full ticket interval.

## Run the tests

Install the tested compiler with `python -m pip install 'mojo==1.2.0'` in a
virtual environment. From the repository root, use `mojo run -I mojo your_program.mojo`
to import the package or run `mojo/tests/run.sh` to run its tests. Set `MOJO`
to the absolute compiler path if it is outside your `PATH`.

The suite covers single-threaded protocol cases, workers running concurrently
through POSIX threads, and compile-time rejection of invalid API use.
