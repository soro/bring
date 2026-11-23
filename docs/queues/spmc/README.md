# SPMC broadcast queue

`SpmcBroadcastQueue` is a bounded queue with one producer. Each subscriber
receives every item published from its registration point until it leaves.
The queue combines segment pins,
two publication cursors, and an admission protocol that lets new readers join a
running producer. Git commit `93763ed` preserves the earlier fixed-size
experiments and the initial proposal in `docs/segmented_spmc_broadcast_queue.md`.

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

With `produce_batch`, the callback initializes the entire offered span. With
`produce_up_to`, it initializes a prefix and returns its length. All subscribed
readers see only that prefix. The writer returns zero and publishes nothing if
the callback reports zero or more than the offered count. Both methods skip the
callback when no space is available.

Callbacks must be nonthrowing and must neither reenter nor move/reset/destroy
their endpoint. Borrowed references and
spans expire on callback return; debug builds check overlapping operations.
Consumers see `const T`. Copy buffers must not overlap the ring. Destruction or
`reset()` unregisters a reader; a default-constructed, reset, or moved-from reader
can only be destroyed, reset, or assigned. Endpoints retain shared ownership, but
ordinary data operations perform no reference-count updates. Writer destruction
does not publish an end-of-stream marker.

Payloads must be trivially destructible. `try_emplace` accepts nonthrowing
constructors, including non-default-constructible and non-copyable types. Copy
publication requires a trivial copy constructor as well as trivial copyability;
single-item copying also requires a nonthrowing copy constructor. Both in-place
batch methods require trivial default construction. The payload is one flat,
cache-line-aligned `T[Capacity]` allocation, with no slot headers or padding.
The allocation returns a typed array pointer; element lifetimes start on write.
There is no `std::launder` or `std::start_lifetime_as` in the data path. This uses
the C++23 rules for implicit array creation by `operator new` and suitable returned
pointers in [intro.object](https://timsong-cpp.github.io/cppwp/n4950/intro.object).

## What was unsafe in the earlier experiments

The useful ideas are separate availability and reclamation, a coarse publication
cursor, cached reader limits, and pinning the next segment before releasing the
old one. The following details cannot be carried over unchanged:

* **Registration at an exact boundary can deadlock.** Both fixed-size experiments
  select `segment(write_pos)` for a new reader. If the writer has just completed
  a segment, that pins the segment it needs to enter next. The writer then sees a
  nonzero count, while the new reader waits for the write that has been blocked.
* **The two-snapshot registration check does not reserve an incarnation.** Even
  under sequential consistency, take capacity 16 and segment length 4. A joiner
  snapshots tail 2 and pauses. The writer advances to 16, sees segment 0 empty,
  enters it, and publishes item 16 (tail 17). The joiner increments segment 0 and
  accepts because `17 - 2 < 16`. But the writer has already obtained permission to
  overwrite positions 2 and 3 while that joiner might read their old payloads.
  Making the increment sequentially consistent does not fix this schedule.
  Separately, acquire loads on the writer position do not create the missing
  synchronization with the producer's count check.
* **Unsigned `>`/`>=` tests are not rollover-safe.** The fixed-size experiments
  eventually misinterpret positions after integer wrap. The candidate uses
  bounded modular distances and tests with an eight-bit position counter.
* **Mutable pointers and overlapping producer guards weaken the API.** Multiple
  broadcast readers must not mutate shared payload. The second experiment permits
  multiple outstanding write guards; completing them out of order can expose
  incomplete slots or regress the published cursor. Constructor exceptions can
  also publish an unfinished guard. Callback borrows and nonthrowing construction
  remove those protocol states from the new API.
* **The variable-length buffer needs separate repair.** Its masked segment index
  makes the `pos == BufferSize` generation increment unreachable. It publishes
  `HDR_PAD` before clearing the next segment's old header, allowing a reader to
  follow the link too early. Oversized requests can recurse indefinitely, and
  explicitly aligned allocation is paired with the ordinary array deleter.
  Its existing wrap tests also omit sequence checks. Variable-length framing is
  therefore not part of this fixed-element candidate.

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
   pin between its successful check and reopening. New-incarnation readers cannot
   enter it before opening and publication. The producer's opening store therefore
   cannot erase a live pin.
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
(smaller when the capacity requires it). This is a candidate setting, not a
benchmark-selected optimum. Publication blocks are logical cursor intervals.

| Path | Shared control operations |
| --- | --- |
| Ordinary item write | One exact-cursor release store |
| Publication boundary | One additional coarse-cursor release store |
| Producer segment transition | One acquire count load, one closing RMW, one opening release store; also update protected `begin` |
| Cached item read | None |
| Reader publication refresh | Coarse acquire load; exact acquire load only on fallback |
| Reader segment transition | One relaxed increment and one release decrement |
| Registration/destruction | Cold registration count, pin changes, shared ownership; registration also scans admission words |

The two cursors use 128 bytes at 64-byte alignment. Four segment records use
256 bytes; the cold registration counter uses another 64. Thus control records
total 448 bytes, independent of subscriber count, including the allocation pointer
on the cold registration line. The shared-ownership control block is additional.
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
This candidate does not establish a universal winner for that tradeoff.

Coarse publication helps when readers lag far enough to use it. Caught-up readers
still load the fine cursor, and payload lines can still bounce when the producer
and readers access adjacent items. No cursor arrangement removes that cost.

## Assembly and verification

In `bring-bench`, `cpp/queues/spmc/spmc_codegen.cpp` exposes the entry
points for inspecting 64-byte payloads. Bring commit `93763ed` preserves
the earlier implementation used for the comparison below.

With Clang 22 and GCC 16 on x86-64, the candidate's ordinary write and cached read
are fully inlined, with no stack spills or locked instructions on those paths.
Direct construction from a sequence also goes straight to ring storage. A cached
read has one limit comparison; the old reader checks both publication and segment
limits. The old out-of-line transition helpers introduce saved registers/stack
traffic in these wrappers. The new boundary code contains the expected `lock or`
on the producer and `lock inc/dec` (GCC: `lock add/sub`) on the reader. These are
instruction-path observations, not measured cycle or throughput claims.

Counts below include `ret`, use portable SSE code (no `-march=native` or LTO), and
follow successful paths that cross neither a publication nor reclamation boundary.
Read counts assume an already-acquired prefix. The immutable payload pointer is
cached in each endpoint, eliminating a dependent load from ordinary reads without
increasing the endpoint's cache-line footprint.

| 64-byte copy path | Candidate Clang / GCC | Original Clang / GCC |
| --- | --- | --- |
| Write | 23 / 23 instructions | 31 / 31 instructions |
| Cached read | 17 / 17 instructions | 30 / 27 instructions |

A callback reading only the sequence field uses 11 instructions in either compiler
on the candidate's cached path. These wrappers demonstrate code generation;
surrounding application loops can optimize differently.

The tests cover five geometries, one-item segments, aligned noncopyable payloads,
tail subscription at every ring offset, full queues, skipped backlog, endpoint
moves/destruction, batch continuity, eight-bit rollover, registration while a
constructor is paused, four concurrent readers, and concurrent registration churn
without a permanent reader. Sanitizers check executed schedules; neither stress
tests nor x86 assembly inspection exhaust all C++ memory-model executions.
No throughput benchmarks were run while the machine was occupied by OpenROAD.

Validation on the final candidate: 41 debug tests (including borrow assertions),
40 release tests with Clang and GCC, header smoke tests, 40 tests under combined
ASan/UBSan, and seven concurrency/safety tests under TSan. LeakSanitizer is disabled
for the ASan run in this environment. The TSan cases include reader churn and
multi-reader payload verification across eight-bit rollover. The GCC build uses
`-Wall -Wextra -Wpedantic`; sanitizer builds use `-O1 -g -DNDEBUG`.

## Rust

`bring::queues::spmc::SpmcBroadcastQueue::<T, N>::create()` returns the sole writer
and a clonable subscription handle. Call `try_subscribe` before publishing to
receive the next item. A subscription attempt that races a transition can
return `None`. Each reader has its own pin and can copy a value with `try_pop`
or borrow it with `try_consume`. Dropping the reader releases its pin.
[Rust implementation](../../../rust/src/queues/spmc.rs)

Broadcast writers also accept a destination initializer with `try_emplace` and
lend a contiguous part of the current segment with `produce_up_to`. Each
successful batch publishes exactly the initialized prefix to subscribers.
[Initializer](../../../rust/src/queues/init.rs) · [Batch API](../../../rust/src/queues/write_batch.rs)

## Mojo

`SpmcBroadcastQueue` returns one writer and a copyable subscription handle. Each
successful subscription owns a segment pin. Moving the reader transfers the
pin. Destruction releases it, or call `reader^.unsubscribe()` to release it
at a specific point. [Mojo broadcast API](../../../mojo/README.md#broadcast-to-subscribers)
