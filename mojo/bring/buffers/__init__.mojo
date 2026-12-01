"""Bounded buffers for variable-length records.

Use `SpscByteRing` to transfer records to one reader with cached segment
addresses. Choose `RecordBankedSpscByteRing` to compute the addresses.
Use `SpmcBroadcastByteRing` to publish through each record's header for every
current subscriber, or `SizeWeightedSpmcByteRing` to publish through banks.
In the signatures below, `Ring` denotes a factory with its geometry supplied.

### Create and distribute endpoints

- SPSC: `Ring.create()` returns `writer: Ring.Writer` and
  `reader: Ring.Reader`. `endpoints^.split(use)` moves both into
  `use: def(var Ring.Writer, var Ring.Reader)`.
- Broadcast: `Ring.create()` returns `writer: Ring.Writer` and
  `subscriptions: Ring.Subscriptions`. `endpoints^.split(use)` moves both
  into `use: def(var Ring.Writer, var Ring.Subscriptions)`. The subscription
  handle is copyable. `subscriptions.try_subscribe() -> Optional[Ring.Reader]`
  joins at an observed tail and can be retried after a failed registration.
  `reader^.unsubscribe()` consumes the reader and releases its segment pin.
  Destruction also releases it.

### Write and consume a record

```text
writer.try_write(source: ImmSpan[UInt8, _]) -> Bool
writer.try_write_with(size: Int, fill: def[o: MutOrigin](MutSpan[UInt8, o])) -> Bool
reader.try_consume(consume: def[o: ImmOrigin](ImmSpan[UInt8, o])) -> Bool
```

The first writer method copies a complete record. The second lends its
destination to a non-raising callback. Initialize every payload byte before
returning. `Ring.max_record_size` is the largest supported payload in bytes.
For a dynamic length, check `0 <= size <= Ring.max_record_size` before a
retry loop: an invalid length and temporary lack of space both return
`False`. Zero-length records are valid. The reader lends one immutable
record to a non-raising callback and returns `True` after delivering it.
Both endpoints skip their callback on failure. Keep the payload span and
any pointer derived from it within the callback.
"""

from .spmc import InlineHeaderSpmcByteRing, SizeWeightedSpmcByteRing, SpmcBroadcastByteRing
from .spsc import CachedRecordBankedSpscByteRing, RecordBankedSpscByteRing, SpscByteRing
