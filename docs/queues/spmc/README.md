# SPMC broadcast queue

`SpmcBroadcastQueue` is a bounded queue with one producer. Each subscriber
receives every item published from its registration point until it leaves.
Segment pins protect the payload while readers borrow it. The writer publishes
the exact end of the initialized prefix on every commit. For blocks larger
than one item, a second cursor marks the end of the last completed block.
New readers can join a running producer.

## API and storage

```cpp
#include <bring/queues/spmc/spmc_broadcast_queue.hpp>

auto [writer, subscriptions] = bring::SpmcBroadcastQueue<int, 16384>::create();
auto reader = subscriptions.try_subscribe();
if (reader && writer.try_emplace(42)) {
    reader->try_consume([](const int& value) noexcept {
        // Consume value here. Do not retain the reference.
    });
}
```

The optional third template argument accepts the same named fields as the
[SPSC queue](../spsc/README.md#api-and-ownership). For example,
`SpmcBroadcastQueue<int, 16384, {.reclamation_segments = 2}>` uses two reclamation
segments. The default count is four, or two for a two-slot queue. The default
publication block contains eight items or one segment, whichever is smaller.
The number of subscribers is determined at runtime.

`Writer` and `Reader` are move-only and individually confined to one thread at a
time. The copyable `Subscriptions` handle supports concurrent `try_subscribe()`
calls. A successful registration starts at the committed tail acquired during
registration; concurrent publications can fall on either side of that snapshot.
Earlier history is skipped. Existing subscribers never lose unread items.

Registration makes one bounded scan and returns `std::nullopt` on contention or
when it misses the moving admission window. Retry policy belongs to the caller.
It works with an idle producer, including before the first write. No operation
contains a retry loop, pause, yield, sleep, mutex, or wait for another thread.
This is a bound on the queue's protocol, not a claim that arbitrary user callbacks
or the platform's shared-ownership machinery have a hard real-time bound.

The writer provides `try_emplace`, `try_write`, `write_batch`, `produce_batch`, and `produce_up_to`.
The reader provides `try_consume`, `try_read`, `consume_batch`, and `reset`.
Batches accept a contiguous prefix ending no later than the next reclamation
segment boundary. Single-item construction from arguments avoids an intermediate
payload and performs no construction on a failed write.

`try_write` copy-constructs one item in its slot and requires trivial,
nonthrowing copy construction. `write_batch` copies the accepted prefix with
`memcpy` and requires both trivial copyability and trivial copy construction.
Supply a contiguous span of live, initialized `T` objects. Keep the source
bytes readable and stable throughout the call, with storage disjoint from the
ring. Base subobjects and members declared `[[no_unique_address]]` are excluded,
including when the span has one element.

With `produce_batch`, the callback initializes the entire offered span and
returns `void`. With `produce_up_to`, it initializes a prefix and returns its
length as an integral type other than `bool`. All subscribed readers see only
that prefix. The writer publishes the prefix when its length is between one
and the size of the offered span, inclusive. Any other count publishes nothing
and returns zero. Both methods skip the callback when no space is available.

`reader.consume_batch` lends a contiguous span of published items to a
callback returning `void`. On return, the subscriber consumes the whole
span. The method returns its length, or zero if the callback was skipped.

Callbacks must be nonthrowing. Keep borrowed references, pointers, and spans
within the callback. Wait for a callback or payload constructor to return before
using, moving, resetting, or destroying its endpoint.
Multiple subscribers can borrow the same `const T&` simultaneously.
Synchronize any writes to shared state, including mutable members and shared
objects reached through the payload.

If `reader` is the optional returned by `try_subscribe()`, `reader.reset()`
destroys the reader, releases its pin, and makes `if (reader)` false.
`reader->reset()` unregisters the reader and leaves the optional engaged.
A default-constructed, reset, or moved-from `Reader`
can only be destroyed, reset, or assigned. Endpoints retain shared ownership, but
ordinary data operations perform no reference-count updates. Writer destruction
does not publish an end-of-stream marker.

Payloads must be trivially destructible. `try_emplace` accepts nonthrowing
constructors, including non-default-constructible and non-copyable types. `try_read`
assigns into an existing object and requires trivial, nonthrowing copy
assignment. If the destination is a union whose storage overlaps another
member, use `try_consume` and copy the active member explicitly.
`try_consume` also accepts nonassignable payloads. [Union copy requirements](../spsc/README.md#copying-payloads)

Both in-place batch methods require trivial default construction. The payload
is one flat, cache-line-aligned `T[Capacity]` allocation, with no slot headers
or padding.
The allocation returns a typed array pointer; element lifetimes start on write.
There is no `std::launder` or `std::start_lifetime_as` in the data path. This uses
the C++23 rules for implicit array creation by `operator new` and suitable returned
pointers in [intro.object](https://timsong-cpp.github.io/cppwp/n4950/intro.object).

## Admission and reclamation invariants

Let `N` be capacity, `R` the number of reclamation segments, and `S = N/R`.
Each segment has one cache-line-isolated atomic word containing a closed-admission
bit and a pin count. A separate, protected `begin` records its logical start.
Only the current writer segment admits new readers. All other segments have the
closed bit set. There can briefly be no open segment during a transition.

The producer enters the next segment only after an acquire load observes
**closed and zero pins**. It then closes the old segment with an atomic RMW,
sets the new segment's `begin`, and release-stores the new open state. It opens
before constructing or publishing the first item. An unsuccessful capacity check
leaves the current segment open, so readers can still register while it is full.

A new reader first reserves a slot in a cold registration count, then CAS-pins an
open segment with acquire ordering. Only after success does it read `begin` and
the exact publication cursor. If the writer has moved farther ahead, registration
pins the segment containing the last item of that snapshot before dropping the
original pin. For an opened but empty segment, it retains the original pin.
This preserves tail subscription without ever pinning an unentered future segment.
The cold count caps total registrations below the pin field's limit, including
in-progress registrations, so merging readers cannot overflow a segment count.

At an exact segment boundary, a joiner can observe the same published tail in
two different states. If the producer has just filled its current segment, the
reader pins that segment while it waits for the next publication. If the
producer has already opened the successor, the reader can pin the empty
successor because the producer has already acquired permission to write there.
Pinning a future segment before the producer checks it would block both parties.

The central safety argument is inductive over segment transitions:

1. **Admission and closure are ordered on the same atomic.** A successful
   registration CAS is either before the producer's closing RMW, or after a later
   reopening. In the first case closure preserves its pin; in the second it joins
   the newer incarnation and reads the newer protected `begin`. A delayed CAS
   needs no generation comparison. The producer cannot miss the earlier pin by
   loading a pre-closure zero on its next lap.
2. **An established reader holds a pin behind the producer.** It may add a pin
   to a later segment only after acquiring publication for that segment, while
   still retaining its earlier pin. The producer would have to cross the earlier
   pin to reuse that later segment. Registration's longer jump uses the same rule.
   Readers caught up at a boundary retain the old pin until the next segment has
   published data. They do not reserve unwritten future storage.
3. **Handoffs cannot open a reclamation gap.** The new pin increment precedes the
   release decrement of the old pin. Acquiring the old segment's zero orders the
   producer after that increment. Other readers' RMWs preserve the release sequence.
   Following the producer around the ring, it either encounters the old pin or
   is ordered after the handoff and must observe the new one or a later release.
   Consequently an empty closed segment cannot acquire a valid old-incarnation
   pin between its successful check and reopening. The opening store admits the first pin of the new
   incarnation. A reader must separately acquire publication before it can read
   payload there.
4. **Publication orders payload reads; unpinning orders reuse.** Both cursors are
   release-stored after construction. Readers acquire a cursor before reading its
   certified prefix. All callback reads precede their eventual release decrement.
   Between opening and reuse, count changes are RMWs, so the producer's acquire of
   zero synchronizes with the releases of all departing readers, not just the
   final one. Payload accesses and lifetime replacement are thus ordered.

These arguments use atomic modification order, acquire/release synchronization,
and RMW release sequences from C++23
[atomics.order](https://timsong-cpp.github.io/cppwp/n4950/atomics.order) and
[intro.races](https://timsong-cpp.github.io/cppwp/n4950/intro.races).
They do not rely on an x86-only store-order assumption.

Positions wrap modulo an unsigned counter. Capacity is a power of two strictly
below half its range. A held pin prevents a live reader from being lapped; readers
accept only acquired distances in `[1, N]`. Acquiring admission also orders the
subscriber after the publications preceding that incarnation's opening, so a
subscriber paused across arbitrary earlier laps does not accept an ancient coarse
cursor. The coarse cursor is refreshed at least every publication block, and that
block fits within a reclamation segment. Cached limits end at a segment boundary,
so one common-path check covers both availability and a required pin transfer.

## Expected costs and tradeoffs

Default geometry is four reclamation segments and eight-item publication blocks
(smaller when the capacity requires it). Publication blocks are logical
cursor intervals.

| Path | Shared control operations |
| --- | --- |
| Ordinary item write | One exact-cursor release store |
| Publication boundary | One additional coarse-cursor release store for blocks larger than one item |
| Producer segment transition | One acquire count load, one closing RMW, one opening release store; also update protected `begin` |
| Cached item read | None |
| Reader publication refresh | One exact acquire load for one-item blocks. With larger blocks, load the coarse cursor and fall back to exact if needed. |
| Reader segment transition | One relaxed increment and one release decrement |
| Registration/destruction | Cold registration count, pin changes, shared ownership; registration also scans admission words |

At 64-byte alignment, C++ uses 64 bytes for publication with one-item blocks
and 128 bytes with larger blocks. Four segment records use 256 bytes and the
cold registration counter uses another 64. This gives 384 or 448 bytes of
control records respectively, including the allocation pointer on the cold
registration line. The total is independent of subscriber count.
The shared-ownership control block is additional.
Each endpoint caches its payload pointer and is 64 bytes in the tested release
configuration. The payload
allocation contains exactly `N*sizeof(T)` requested bytes; allocator overhead is
additional. Cache-line isolation assumes the configured line size matches the
machine. Segment payload boundaries are line-aligned when `S*sizeof(T)` is a
multiple of that size.

The producer's boundary work is independent of subscriber count. Consumers still
contend with one another on the segment counters: two RMWs per `S` items per reader.
Increasing `S` amortizes that traffic but retains more consumed storage and makes
each segment a larger shared region. A caught-up reader at a boundary can retain
one whole consumed segment until the next publication or unregistration. Large
subscriber counts with synchronized transitions could favor per-reader progress
cursors, at the cost of producer scanning and a different registration protocol.

Coarse publication helps when readers lag far enough to use it. Caught-up readers
still load the fine cursor, and payload lines can still bounce when the producer
and readers access adjacent items. No cursor arrangement removes that cost.

## Assembly and verification

In `bring-bench`, `cpp/queues/spmc/spmc_codegen.cpp` exposes entry points for
inspecting 64-byte payloads. An x86-64 code-generation review with Clang 22
and GCC 16 measured 23 instructions for a successful write and 17 for a
cached read, including `ret`. Both paths stayed within their current segments
and publication blocks. A callback reading only the sequence field used 11
instructions in the cached read path. [Recorded assembly review](https://github.com/soro/bring/blob/c5936f9fba50f59f4f6a1128511566fb73af75d1/docs/queues/spmc/README.md#assembly-and-verification)

The C++ tests cover tail subscriptions at segment boundaries, pinned-segment
backpressure, partial batches, counter wrap, and concurrent registration and
destruction while the producer advances. [Broadcast queue tests](../../../cpp/tests/queues/spmc/test_spmc_broadcast_queue.cpp)

## Rust

`bring::queues::spmc::SpmcBroadcastQueue::<T, N>::create()` returns the sole writer
and a clonable subscription handle. Call `try_subscribe` before publishing to
receive the next item. A subscription attempt that races a transition can
return `None`. Each reader has its own pin and can copy a value with `try_pop`
or borrow it with `try_consume`. For example, `reader.try_consume(|item| item.id)`
returns `Some(id)` if a record was visible and `None` if the reader saw no
record. Existing callers that use a callback for its side effects can check
`reader.try_consume(handle).is_some()` for the former success flag.
Dropping the reader releases its pin.
[Rust implementation](../../../rust/src/queues/spmc.rs)

Use `writer.try_push_with(|| make_record())` to construct a value only when
the queue has room. A blocked writer returns `false` without calling the
factory. A panic in the factory leaves the item unpublished.
Broadcast writers also accept a destination initializer with `try_emplace` and
lend a contiguous part of the current segment with `produce_up_to`. Each
successful batch publishes exactly the initialized prefix to subscribers.
[Initializer](../../../rust/src/queues/init.rs) · [Batch API](../../../rust/src/queues/write_batch.rs)

## Mojo

`SpmcBroadcastQueue` returns one writer and a copyable subscription handle. Each
successful subscription owns a segment pin. Moving the reader transfers the
pin. Destruction releases it, or call `reader^.unsubscribe()` to release it
at a specific point. [Mojo broadcast API](../../../mojo/README.md#broadcast-to-subscribers)
