# Bring for Mojo

Bring for Mojo 1.2.0 provides nine bounded queues and byte buffers. Choose by
who needs to receive each item and whether its size is known at compile time.

## API reference

| Delivery | Fixed-size values (`bring.queues`) | Variable-length records (`bring.buffers`) |
| --- | --- | --- |
| One producer and one consumer | [`BankedSpscQueue`, `TwoTierSpscQueue`](#one-producer-and-one-consumer) | [`RecordBankedSpscByteRing`, `CachedRecordBankedSpscByteRing`](#fill-a-variable-length-record) |
| One producer and every current subscriber | [`SpmcBroadcastQueue`](#broadcast-to-subscribers) | [`SizeWeightedSpmcByteRing`, `InlineHeaderSpmcByteRing`](#broadcast-variable-length-records) |
| Multiple producers and one consumer per item | [`MaskedMpmcQueue`, `RotatingMaskedMpmcQueue`](#share-work-among-consumers) | — |

To generate the compiler's JSON reference from the repository root, run

```sh
mkdir -p build/docs/mojo
mojo doc --diagnose-missing-doc-strings --Werror -I mojo mojo/bring -o build/docs/mojo/bring.json
```

The JSON includes public declarations and their compile-time parameters. Mojo
1.2 omits methods on private types behind public aliases. The sections linked
above cover those endpoints, including the byte-buffer readers and writers,
broadcast subscriptions, and MPMC ticket results.

Each factory's `create()` returns the endpoints that participate in that
protocol. A writer or reader can move between workers while idle and keeps
the storage alive. Its active callback borrows the endpoint until it returns.
The caller chooses when to retry an unsuccessful operation.

Mojo 1.2 treats underscored fields as internal by convention. Reconstructing
an endpoint from those fields can give two writers the same slot. Obtain
endpoints through the public factories and subscription handles.

## One producer and one consumer

Use `.writer` and `.reader` locally, or call `endpoints^.split(run)` to
transfer both endpoints to a function that assigns them to workers.
`BankedSpscQueue` publishes into a cache line selected by the item position.
`TwoTierSpscQueue` publishes an exact position after every write and a coarse
position when a write crosses a block boundary. A reader checks the coarse
position first on refill. Both offer the same scalar and batch operations.

<a id="construct-values-directly-in-the-queue"></a>

## Construct values after reserving a slot

```mojo
from bring.queues import BankedSpscQueue, WriteBatch
from std.collections import Span
from std.testing import assert_equal, assert_true

def main() raises:
    var q = BankedSpscQueue[UInt64, capacity=1024].create()
    def fill_slot(mut value: UInt64):
        value = 42

    var received: UInt64 = 0
    def inspect[o: ImmOrigin](ref[o] value: UInt64) {mut received}:
        received = value

    assert_true(q.writer.try_fill_slot(fill_slot))
    assert_true(q.reader.try_consume_ref(inspect))
    assert_equal(received, 42)

    def fill[o: MutOrigin](mut batch: WriteBatch[UInt64, o]):
        _ = batch.push(43)
        _ = batch.try_emplace(lambda () -> UInt64: 44)

    assert_equal(q.writer.produce_up_to(32, fill), 2)
    for expected in range(43, 45):
        assert_equal(q.reader.try_pop().value(), UInt64(expected))

    var values: Array[UInt64, 3] = [45, 46, 47]
    assert_equal(q.writer.write_batch(Span(values)), 3)
    for expected in values:
        assert_equal(q.reader.try_pop().value(), expected)
```

`try_fill_slot` default-initializes a fresh payload after securing capacity.
The non-raising callback receives a mutable reference to the actual slot. It
can read the initial value and set fields using the slot's address. The writer
publishes after the callback returns. A custom payload must declare
`Defaultable` conformance and provide its non-raising default initializer to
use this writer method. `try_consume_ref` lends an immutable reference to the
published slot until its callback returns. Keep either reference and any
pointer derived from it inside the callback. Failed operations skip the
callback. All five typed queues offer both methods.

`try_emplace` invokes its non-raising factory only when a slot is writable.
The factory returns the value for that slot. For register-passed payloads,
the constructor and the scalar `try_consume` callback can observe a different
address from the slot. Use `try_push` for an existing value or `try_consume` to
inspect the published item during a callback. Payloads must support trivial
copying and destruction. For use across threads, choose values whose contents
can be transferred safely. A pointer field still needs its own lifetime and
synchronization protocol.

`produce_up_to` offers at most the requested count and stops at the physical
ring end. The callback receives a `WriteBatch` (also exported as `SpscBatch`).
It can append a value with `push` or construct one with `try_emplace`.
The writer publishes the initialized prefix when the callback returns.
A synchronous foreign function can write into `batch.unsafe_spare_ptr()`
up to `batch.remaining()` items. After the call has finished, use
`batch.unsafe_advance(n)` for exactly the number of valid elements it wrote.
A zero prefix publishes nothing. An asynchronous device operation requires
separate ownership of its in-flight memory.

For an existing span of values, `writer.write_batch(values)` copies and
publishes the contiguous prefix that fits. It returns the number of values
accepted. Retry with `values[count:]` if the input extends past the physical
ring end or the available space. An empty span or a full queue returns zero.

Use `reader.consume_batch(maximum, callback)` to borrow several published
values as one `ImmSpan`. The method returns the number consumed. It skips the
callback when the queue is empty or the requested count is zero or negative.
A batch can span multiple reclamation segments and stops at the physical end
of the ring. The writer can reuse each completed segment after the callback
returns.

Scalar reads normally release a completed reclamation segment on the next
read attempt. If the reader is about to go idle, `reader.release()` makes
a just-completed segment available to the writer immediately.

## Fill a variable-length record

```mojo
from bring.buffers import RecordBankedSpscByteRing
from std.collections import ImmSpan, MutSpan
from std.testing import assert_equal, assert_true

def main() raises:
    var ring = RecordBankedSpscByteRing[
        capacity=4096, segments=4, records_per_bank=8, banks=8
    ].create()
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
its four-byte length, must fit in one segment. For an existing byte span,
`writer.try_write(source)` copies the entire record. Both writer methods return
`False` when the requested record exceeds `Ring.max_record_size` or space is
unavailable. An unsuccessful `try_write_with` skips its callback.
`reader.try_consume(read)` returns `True` after delivering the next record
and skips the callback when no record is available.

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
Use `endpoints^.split(run)` to move the writer and subscription handle into
the two arguments of a callback.

```mojo
from bring.queues import SpmcBroadcastQueue
from std.testing import assert_equal, assert_true

def main() raises:
    var q = SpmcBroadcastQueue[UInt64, capacity=1024].create()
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

The typed queue uses exact and coarse publication. Its writer supports
`try_push`, `try_emplace`, `try_fill_slot`, `produce_up_to`, and `write_batch`.
Each reader offers `try_pop`, `try_consume`, `try_consume_ref`, and
`consume_batch`. The scalar and batch calls follow the typed SPSC conventions.
A broadcast batch ends at the current segment boundary so the pin covers the
entire borrow. [Typed slot and batch examples](#construct-values-after-reserving-a-slot)

Readers can drain published items after the writer exits. An empty poll carries
no end-of-stream signal. Broadcast readers can borrow the same item
simultaneously, so the payload and anything reachable
through it must support concurrent immutable access.

### Broadcast variable-length records

Both byte buffers use the subscription API above. The writer offers
`try_write(source)` and `try_write_with(size, fill)`. Each subscribed reader
offers `try_consume(read)` and `reader^.unsubscribe()`.
The writer lends a mutable payload to `fill` and each reader lends an immutable
payload to `read`. [Byte-record example](#fill-a-variable-length-record)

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
    var q = MaskedMpmcQueue[UInt64, capacity=1024, writers=2, readers=2].create()
    var writer = q.writers.pop()
    var reader = q.readers.pop()
    assert_true(writer.try_emplace(lambda () -> UInt64: 42) == MpmcStatus.SUCCESS)
    assert_equal(reader.try_pop().value(), UInt64(42))

    q.writers.append(writer^)
    q.readers.append(reader^)
    assert_true(q.try_reset_quiescent())
```

Move one endpoint to each worker. `try_push`, `try_emplace`, `try_fill_slot`,
`try_consume` and `try_consume_ref` return `MpmcStatus`. `SUCCESS` completes
the operation. `UNAVAILABLE` means
the required slot or epoch is not ready. `CONTENDED` asks the caller to retry
after a lost race or an epoch handoff. A factory runs only after a successful
claim and must be non-raising. A consume callback keeps its slot until return.
Use `try_pop()` for an optional value when the retry reason is unimportant.

`MaskedMpmcQueue` reports `EXHAUSTED` at `Queue.TICKET_LIMIT`. To reset it, drain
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

## Build the local Conda package

The distribution and import names are both `bring`. To build the package from
this checkout and run its tests against the installed library, start at the
repository root and run

```sh
rattler-build build --recipe mojo/conda.recipe/recipe.yaml \
  --output-dir build/mojo-conda -c https://conda.modular.com/max -c conda-forge
```

The package installs `bring.mojoc` for imports such as
`from bring.queues import BankedSpscQueue`. The file holds compiler input
that Mojo specializes for the application's types and target CPU when it builds
the application. Its format depends on the compiler version, so the recipe
pins the compiler that produces and reads it to 1.2.0.
[Mojo precompile reference](https://mojolang.org/docs/cli/precompile/)

When rebuilding the same Bring release for a new compiler, update
`mojo_version` and increment `build.number` in the recipe. For a new Bring
release, update `package.version` and reset `build.number` to zero.
For a community-channel submission, use a Git URL pinned to the full commit ID
or a source archive with its SHA-256 in place of the local source path.
[Mojo package versioning](https://mojolang.org/docs/tools/packaging/#update-your-package)

## License

The Mojo package shares Bring's [MIT or Apache-2.0 license](../LICENSE).
