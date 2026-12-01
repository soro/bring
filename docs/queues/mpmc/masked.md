# Masked MPMC work queues

For a worked example of claiming, publishing, and reusing a slot across
epochs, see the [rotating MPMC queue README](README.md).

`ManualResetMpmcQueue<T, Capacity, Producers, Consumers, BlockSize>` gives each
item to one consumer and lets the caller schedule ticket resets. Its original
name, `MaskedMpmcQueue`, selects the same type. The default `MpmcQueue`
provides the same scalar operations with automatic ticket rollover.
Registration happens at creation. Each move-only
endpoint is used by one thread at a time and keeps its own progress across calls.
Hand it to another thread with external synchronization while idle. A moved-from
endpoint may be reassigned or destroyed.

```cpp
#include <bring/queues/mpmc/manual_reset_mpmc_queue.hpp>

using Queue = bring::ManualResetMpmcQueue<int, 16384, 2, 2, 32>;
auto endpoints = Queue::create();
auto sent = endpoints.writers[0].try_emplace(42);
int value;
auto received = endpoints.readers[1].try_read(value);
```

The manual-reset C++ queue returns `Result::success`, `unavailable`, or `exhausted`.
The rotating queue returns `success` or `unavailable`. A call that switches its
endpoint to a fresh pair returns `unavailable`, and the caller can retry.
An unavailable attempt may have lost a ticket race, encountered a writer that
still owns the head, or reached a slot whose reader is still using it. The caller
chooses whether and how to retry. Claim order is FIFO. Concurrent operations
can complete in a different order. A descheduled ticket owner can hold up
consumption or eventually block reuse, so an individual bounded attempt does
not imply lock-free transfer of messages.

## Where the sharing occurs

Payloads occupy one contiguous array. A block is a range of ticket positions
with shared metadata. Each producer owns a row of ready masks. Each consumer
owns a row of finished masks. The rows start on separate 64-byte boundaries.
Bits identify the individual slots this endpoint has completed. Each successful
operation stores its updated mask with release ordering, so a single item is
immediately eligible even if the rest of its block is empty.

A consumer acquires the producer rows for the block at the head, ORs masks with
the required lap tag, and counts consecutive ready bits from its current
position. This supplies an exclusive upper ticket bound that the consumer
caches. A producer uses the same rule on the consumer rows for the previous
lap before reusing storage. On the first lap all slots are available to writers.
One scan can cover several future claims. A hole at the head can also force a
new scan on every retry.

Each endpoint keeps an exclusive upper bound, `cached_claim_end`, within one
logical block. It also caches the address of its word in its completion row.
The local copy, `completion_word`, holds the lap tag and all the bits that
endpoint has set in the block. Extending the range preserves those bits.
On a cached success the endpoint loads its side's next ticket, claims it with
one relaxed CAS, accesses the payload, sets its bit, and release-stores the
cached word. The exhaustion check runs only on refill. Producers still compete
on one writer cursor and consumers on one reader cursor. The two cursors have
their own cache lines.
The masks reduce the need for the opposite side to poll fine-grained state. They
cannot eliminate same-side ticket contention or transfers of the payload lines.

## Slot lifetime and reuse

- The ticket CAS gives one endpoint exclusive ownership of the claimed position
  for its operation. Only that endpoint publishes completion for the ticket.
- Construction is sequenced before the producer's release store. The consumer
  acquires a mask carrying that ticket's bit before claiming it. Later stores
  by the same producer in that block retain the bit and also order construction.
  ORing words from different producers is safe because each relevant word was
  acquired separately. A cached bound carries these acquisitions on that thread.
- A consumer releases its bit after its callback or copy finishes. A producer
  acquires the corresponding bit before constructing the next occupant.
  An uncompleted consumer therefore retains its slot even if a peer has read
  later tickets.
- The first slot of lap `g+1` can become reusable while a participant still
  needs evidence about the suffix of lap `g`. Each row retains separate words
  for even and odd laps and compares the full tag. Before a writer reaches this
  block in `g+2`, writers have claimed its whole `g+1` block and observed
  retirement of every corresponding `g` slot. The same argument on the read
  side protects the release masks. A delayed attempt with an obsolete ticket
  cannot win its CAS.

Capacity and block size are powers of two. A block contains up to 32 slots.
Both C++ queues require always-lock-free `std::atomic<std::uint64_t>`.
The low `BlockSize` bits of each 64-bit atomic hold a mask and the remaining bits
hold a zero-based lap tag. An initially zero mask grants no slots. Each row
places consecutive blocks of the same lap together. Each endpoint costs
16 bytes of row storage per physical block,
plus alignment. At 16,384 slots, 32 per block and two endpoints on each side,
the rows occupy 32 KiB beside the payload. The manual-reset queue also holds two
claim cursors and the endpoints' private state.

The payload must be trivially destructible. Construction and consumer callbacks
must be nonthrowing so a claimed ticket is always completed. A callback borrows
the slot only during the call. Wait for a callback or payload constructor to
return before using, moving, or destroying its endpoint.
The factory initializes the cursors and row words and skips a payload-wide
zero fill.

## Quiescent maintenance

The manual-reset queue's `ticket_limit` is the number of successful operations
**per side between resets**. At the geometry above it is 70,368,744,161,280
items, about 8.1 days at 100 million items/s. A 32-slot ring with a 32-slot
block reaches its limit in about 23 minutes at the same rate.

`endpoints.try_reset_quiescent()` may be called before or after exhaustion.
Drain the queue, finish every operation and callback, and synchronize with
every worker before calling it. The `Endpoints` object must hold all the
queue's handles. On success it returns `true` and resets the ticket cursors,
all mask rows and every endpoint's private caches. Synchronize again before
workers resume. A nonempty queue, missing handle or handle from another queue
returns `false` and preserves the pending data. The caller establishes
quiescence. Equal claim cursors alone cannot establish that callbacks have
returned.

## Automatic cursor rotation

Include `<bring/queues/mpmc/mpmc_queue.hpp>` and use
`MpmcQueue<T, Capacity, Producers, Consumers, BlockSize, EpochLaps>`.
The optional `EpochLaps` defaults to zero, selecting the full ticket interval.
A positive value chooses that many complete laps. `epoch_ticket_limit` is the
resulting number of items. Two laps at capacity 16,384 force a handoff every
32,768 items.

Each endpoint holds a pointer to its current pair of claim cursors. At an epoch
boundary a caller tries once to set the rotation flag. If another endpoint
holds it, the call returns `unavailable`. Consumers can finish
the old epoch while new writes retry. Before starting a new epoch the caller
acquires the consumer completion bits for **every slot** in the final lap. This
includes earlier consumers that claimed a ticket and paused inside their callbacks.
It then zeroes an unbound cursor pair and atomically clears the shared mask rows.
Clearing the flag with release ordering publishes this reset to endpoints
that acquire it to adopt the new pair. Each adopting endpoint drops its old
private permissions.

A producer or consumer paused before its claim CAS still targets its own old,
saturated cursor. That pair cannot be recycled while the endpoint holds its
binding. With `N = Producers + Consumers`, `N + 1` pairs guarantee a free pair.
Only rotation and rebinding access the binding counts and flag after construction.
At 2P/2C the extra four cursor pairs occupy 512 bytes plus bookkeeping. The
payload and mask arrays are shared across all epochs. A dormant endpoint can
resume several epochs later and join the active pair directly.

## What was checked

The [state-space explorer](../../../cpp/tests/models/masked_mpmc_rollover.py)
models two producers, two consumers and a two-slot ring under sequential
consistency. An endpoint can pause between checking a mask and claiming its
ticket, or between claiming a ticket and completing it. Rotation chooses a
pair from the stored binding counts and transfers the caller's binding in one
step, as the C++ implementation does under the rotation flag. In every
reachable state the explorer independently counts the endpoints bound to each
pair and checks that the stored counts agree.

Across six rollovers the search visited 260,000 states and 845,448 transitions.
Two deliberately incorrect cases demonstrate what the checks catch. Blindly
alternating two pairs lets a paused reader claim an unpublished ticket. Skipping
a binding transfer leaves the total count correct but assigns it to the wrong
pair. Run `python3 cpp/tests/models/masked_mpmc_rollover.py` from the repository
root to reproduce both cases and the full search.

The model treats a peer-mask scan as one observation and abstracts the C++
memory orders. The [native C++ tests](../../../cpp/tests/queues/mpmc/test_masked_mpmc_queue.cpp)
exercise the implementation with delayed constructors and reader callbacks,
readers parked on different pairs across rotations, and concurrent delivery.

## Rust

In Rust, select `ManualResetMpmcQueue` to schedule maintenance explicitly.
`MpmcQueue` and its alias `Endpoints` select automatic rotation. Both policies
accept a value built before `try_push` and return a value from `try_pop`. User code
can unwind on either side of those calls without abandoning a claimed ticket.

`ManualResetMpmcQueue` reports ticket exhaustion through
`TryPushError::Exhausted(value)` and `TryPopError::Exhausted`. Drain the queue
and bring its endpoints back together to call `try_reset_quiescent(&mut self)`.
It verifies that the bundle holds all the endpoints of the same queue and
that the queue is empty before it clears completion masks and cached ranges.
[Rust implementation](../../../rust/src/queues/mpmc.rs)

## Mojo

`ManualResetMpmcQueue` supports an explicit quiescent reset after all endpoints
have been returned to their owner. The rotating variant uses the same scalar
operations. [Mojo work-sharing API](../../../mojo/README.md#share-work-among-consumers)
