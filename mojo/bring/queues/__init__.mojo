"""Bounded queues for fixed-size values.

Use `SpscQueue` or `BankedSpscQueue` for transfer, `SpmcBroadcastQueue` to
deliver each item to every current subscriber, and `MpmcQueue` or
`ManualResetMpmcQueue` to deliver each item to one worker. These signatures
use `Q` for a configured queue type and `T` for its trivially copyable,
trivially deinitializable payload. All callbacks are non-raising.

### Create and distribute endpoints

- SPSC: `Q.create()` returns `writer: Q.Writer` and `reader: Q.Reader`.
  `endpoints^.split(use)` moves both into `use: def(var Q.Writer, var Q.Reader)`.
- Broadcast: `Q.create()` returns `writer: Q.Writer` and
  `subscriptions: Q.Subscriptions`. `endpoints^.split(use)` moves them into
  `use: def(var Q.Writer, var Q.Subscriptions)`. The subscription handle is
  copyable. `subscriptions.try_subscribe() -> Optional[Q.Reader]` joins at
  an observed tail and can be retried after a failed registration.
- MPMC: `Q.create() -> Q` provides `writers: List[Q.Writer]` and
  `readers: List[Q.Reader]`. Move one endpoint from a list to each worker.

### Scalar operations

In these signatures, `Result` stands for `Bool` on SPSC and broadcast, and
for `MpmcStatus` on MPMC. The endpoint calls its callback exactly once on
success. References to slots are valid for the duration of the callback.

```text
writer.try_push(value: T) -> Result
writer.try_emplace(make: def() -> T) -> Result
writer.try_fill_slot(fill: def(mut T)) -> Result

reader.try_pop() -> Optional[T]
reader.try_consume(consume: def(T)) -> Result
reader.try_consume_ref(inspect: def[o: ImmOrigin](ref[o] T)) -> Result
```

`try_fill_slot` additionally requires `T` to conform to `Defaultable`: the
writer initializes the slot before lending it to `fill`. `try_consume_ref`
lends the physical slot. `try_pop` returns an owned value; broadcast readers
each receive a copy. On MPMC, `None` covers all unsuccessful claims. Use
`try_consume` or `try_consume_ref` when the reason matters.

### Batch operations on SPSC and broadcast

```text
writer.write_batch(values: ImmSpan[T, _]) -> Int
writer.produce_up_to(maximum: Int, fill: def[o: MutOrigin](mut WriteBatch[T, o])) -> Int
reader.consume_batch(maximum: Int, consume: def[o: ImmOrigin](ImmSpan[T, o])) -> Int
```

The count is the published or consumed prefix. Retry a partial write with
the remaining source. A batch is contiguous and can end at physical wrap
(SPSC) or at the current segment boundary (broadcast). A nonpositive
maximum or lack of available items or space skips the callback.

During `produce_up_to`, the writer lends a `WriteBatch[T, o]` (also named
`SpscBatch`). `push` and `try_emplace` append one value if space remains.
A synchronous foreign writer may initialize up to `remaining()` consecutive
slots through `unsafe_spare_ptr()`, then record exactly that count with
`unsafe_advance` before the callback returns.

```text
batch.remaining() -> Int
batch.push(value: T) -> Bool
batch.try_emplace(make: def() -> T) -> Bool
batch.unsafe_spare_ptr() -> Pointer[T, origin_of(batch)]
batch.unsafe_advance(count: Int)
```

For external storage, `WriteBatch[T, o](unsafe_base=ptr, length=n)` requires
exclusive access to `n` contiguous uninitialized slots at `ptr: Pointer[T, o]`.
A queue supplies this storage when it invokes `produce_up_to`.

### Operations specific to a topology

- SPSC: `reader.release()` releases a just-completed reclamation segment
  before the next read. A partly consumed segment remains held.
- Broadcast: `reader^.unsubscribe()` consumes the reader and releases its
  segment pin immediately. Destruction also releases it.
- MPMC: `MpmcStatus.SUCCESS` completes a claim. `UNAVAILABLE` means the
  next slot or interval is not ready. `CONTENDED` asks the caller to retry.
  The manual-reset variant can also return `EXHAUSTED` at `Q.TICKET_LIMIT`.
  After draining and synchronizing with every worker, return all endpoints
  to their original lists. `q.try_reset_quiescent() -> Bool` starts a new
  interval on success. `MpmcQueue` rotates automatically.
"""

from ._storage import WriteBatch
from .mpmc import (
    ManualResetMpmcQueue,
    MaskedMpmcQueue,
    MpmcQueue,
    MpmcStatus,
    RotatingMaskedMpmcQueue,
)
from .spmc import SpmcBroadcastQueue
from .spsc import (
    BankedSpscQueue,
    SpscBatch,
    SpscQueue,
    SpscReader,
    SpscWriter,
    TwoTierSpscQueue,
)
