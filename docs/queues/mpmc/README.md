# Rotating masked MPMC queue

`MpmcQueue` is a bounded FIFO work queue for multiple producers
and multiple consumers. Each item goes to one consumer. The payload lives in
one contiguous ring. Producers and consumers claim positions one item at a time,
but they can learn which positions are safe to use several items at a time.
This lets each endpoint do less polling of cache lines written by the other side.

`MpmcQueue` rotates its ticket cursors automatically. The same type is
available as `RotatingMaskedMpmcQueue`. To choose when to drain the queue
and reset its cursors, use the [manual-reset queue](masked.md).

## The three parts of the queue

| Part | What it tells an endpoint |
| --- | --- |
| Payload ring | Where the item lives. Ticket `t` uses slot `t % Capacity`. One trip around the ring is a *lap*. |
| Two claim cursors | Who gets the next ticket. Producers compete on the write cursor, consumers on the read cursor. Each cursor has its own cache line. |
| Completion masks | When the other side may touch the payload. Each producer records the slots it has finished constructing. Each consumer records the slots it has finished using. |

Claiming a ticket and finishing the work are separate events. A producer can
win ticket 1 and pause in its constructor while another producer finishes
ticket 2. The write cursor has advanced past both, but a consumer can safely
read ticket 1 only after its producer publishes it. On the return trip, a
consumer can claim an item and spend time in its callback. The producer needs
to know when that callback has finished before reusing the slot.

## Reading a block of four slots

A *block* is a group of adjacent ticket positions. Each endpoint uses one
mask to track its own completions in that block for the current lap. The
payload array has no block headers. Consider a four-slot ring with one
four-slot block. Producer A has finished tickets 0 and 2. Producer B has
claimed ticket 1 and is still constructing it. The rightmost bit represents
ticket 0.

| Producer row | Ready bits | What the reader learns |
| --- | --- | --- |
| A | `0101` | Slots 0 and 2 are ready. |
| B | `0000` | B has nothing ready yet. |
| Bitwise OR | `0101` | A reader starting at 0 can claim 0. The gap at 1 stops it there. |

When B publishes `0010`, the combined mask becomes `0111`. A reader at ticket
1 can now cache the exclusive limit 3. It can attempt to claim tickets below 3
without scanning the rows again. Another consumer can still win either ticket.
The cached limit tells a consumer **which tickets are ready**. A successful
compare-and-exchange (CAS) on the read cursor tells it **which ticket it owns**.
Consumers therefore claim items in FIFO order even when their callbacks finish
out of order.

## Following one item through the ring

1. A producer claims a write ticket, constructs the item, then **release-stores**
   its updated ready mask. Each item is published as soon as construction finishes.
2. A consumer **acquire-loads** the producer masks when its cached range runs
   out. It combines bits for the requested lap, claims a ready ticket, and
   passes a reference to its callback. After the callback returns, it
   **release-stores** its bit in its own completion row.
3. On the first lap, all slots start free. On subsequent laps the producer
   **acquire-loads** consumer masks to find a consecutive range it can reuse.
   For example, writing ticket 4 into slot 0 requires the completion bit for
   ticket 0, even if other consumers have already finished tickets 1 and 2.

These acquire/release pairs order the payload accesses. The ticket CAS can
use relaxed ordering because its job is to assign ownership. On a cached
success an endpoint loads its side's cursor, wins one CAS, accesses the item,
and stores its updated mask. Each row starts on a 64-byte boundary and has
one writer during ordinary operation. On machines with 64-byte cache lines,
different producers update separate lines, as do different consumers.
Updating a mask takes a store. Peers on the same
side still contend on their claim cursor. A scan costs one acquire load per
endpoint on the opposite side. It can cover the rest of the current block
when all its bits are set, while a gap at the head can force a scan on every retry.

## Reusing the ring and its tickets

**Slot reuse happens every lap.** Each mask word contains a lap number and
one completion bit per slot in its block. Each row keeps two words per
physical block, one for even laps and one for odd laps. In the example, a
producer can publish ticket 4 as soon as slot 0 is released while a reader
still needs the ready bits for tickets 1 through 3. Alternating words keeps
that earlier evidence available. Checking the full lap number distinguishes
older visits to the same word.

**Cursor rotation happens once per epoch.** The lap number has to fit beside
the bits in a 64-bit word, and the tickets themselves are finite. An epoch
ends on a whole-lap boundary before either field can overflow. Ticket numbers
then restart at zero. The same payload ring serves every epoch.

Rotation has to account for a thread paused on either side of its claim.

- **Paused after a claim.** Suppose the epoch ends after ticket 7. One
  consumer holds ticket 6 in its callback while another finishes ticket 7.
  Both claim cursors now read 8. Starting over would let a producer overwrite
  the first consumer's item. An endpoint attempting rotation first tries to
  acquire exclusive access to the rotation state. It returns on contention.
  On success, it checks that the read cursor reached the limit, then acquires the
  completion bits for **every slot in the final lap**. Rotation can proceed
  once that includes ticket 6.
- **Paused before a claim.** A thread may have loaded ticket 0 and stopped
  just before its CAS. Resetting the same cursor to 0 would let that stale CAS
  succeed in a later epoch. Each endpoint therefore stays bound to a specific
  *pair* of cursors. The endpoint performing rotation resets an **unbound**
  pair, clears the shared mask rows, and makes that pair active. The paused
  thread's CAS still targets its old cursor, which stays at the epoch limit
  as long as that endpoint is bound to it.

Each pair has a count of endpoints bound to it. At creation, all `N`
endpoints are bound to pair zero. With `N + 1` pairs, at least one count
must be zero. The caller that rotates selects a zero-count pair and moves
its own binding to it before releasing the rotation state. Other endpoints
keep their old bindings, even if they sit out several epochs. When one resumes
and sees its cursor exhausted, it transfers its count from the old pair to
the active pair and discards its cached range.

The caller retries after rotation or rebinding. C++ reports `unavailable`, Rust reports `Contended`, and Mojo
reports `CONTENDED`. C++ guards rotation with one acquire test-and-set on an
atomic flag and clears it with release ordering. Mojo uses a compare-exchange,
and Rust uses a mutex try-lock. Ordinary claims skip this work. Rotation costs
a final-lap scan and a clear of all mask rows.

## Using it in C++23

The rotating and manual-reset queues both require always-lock-free 64-bit
atomics for their ticket cursors and completion masks. The headers check
`std::atomic<std::uint64_t>::is_always_lock_free` at compile time.

```cpp
#include <bring/queues/mpmc/mpmc_queue.hpp>

int main() {
    using Queue = bring::MpmcQueue<int, 1024, 2, 2>;
    auto endpoints = Queue::create();

    if (endpoints.writers[0].try_emplace(42) != Queue::Result::success)
        return 1;

    int value = 0;
    if (endpoints.readers[1].try_read(value) != Queue::Result::success)
        return 1;
    return value == 42 ? 0 : 1;
}
```

The template arguments are `T`, `Capacity`, `Producers`, `Consumers`,
`BlockSize`, and `EpochLaps`. Capacity is a power of two. Each side has at
least one endpoint. Block size is a power of two up to `min(32, Capacity)`,
which is also the default. `EpochLaps = 0` selects the longest supported epoch.
A small positive value is useful for exercising rotation in tests. With the
four-slot ring above, `EpochLaps = 2` rotates after eight items.

On a target with eight-byte atomic words, the rows cost 16 bytes per block
per endpoint before alignment.
For 16,384 slots, 32 slots per block and two endpoints on each side, that is
32 KiB for the rows, plus the cursor pairs and bookkeeping.

- Give each worker its own move-only endpoint. To hand one to another thread,
  synchronize the transfer while the endpoint is idle.
- Use `try_emplace` to construct in place or `try_write` to copy in. Use
  `try_read` to assign into an existing object with trivial, nonthrowing copy
  assignment. `try_consume` borrows a `const T&` until the callback returns
  and works with nonassignable payloads. `T` must be trivially destructible.
  The chosen construction, copy, or callback must be nonthrowing. A constructor
  or callback must not reenter, move, or destroy its own endpoint.
- In both masked queues, if a `try_read` destination is a union whose storage
  overlaps another member, use `try_consume` and copy the active member
  explicitly. [Union copy requirements](../spsc/README.md#copying-payloads)
- `unavailable` means this attempt transferred nothing. An empty or full queue,
  a lost ticket race, an unfinished slot, or an epoch handoff can all produce
  this result. The caller chooses when to retry. A stalled producer at the
  head can stop consumption, and a stalled consumer can eventually stop slot
  reuse. Delivery depends on ticket owners finishing their work.

See the [rotating queue header](../../../cpp/include/bring/queues/mpmc/rotating_masked_mpmc_queue.hpp)
for endpoints and rotation, the [shared storage header](../../../cpp/include/bring/queues/mpmc/detail/masked_mpmc_storage.hpp)
for claims and masks, and the [queue tests](../../../cpp/tests/queues/mpmc/test_masked_mpmc_queue.cpp)
for the held-callback and dormant-endpoint examples. The
[rollover verification](masked.md#what-was-checked) describes the bounded model
and how to run it.

## Rust

`bring::queues::mpmc::MpmcQueue::<T, CAPACITY, WRITERS, READERS>::create()`
returns the rotating queue’s fixed arrays of writer and reader handles.
`Endpoints` and `RotatingMaskedMpmcQueue` name the same type. A fifth argument
selects the block size and a sixth selects the epoch length in laps. Code using the
former seventh argument can omit `true`. For `false`, use
`ManualResetMpmcQueue<T, CAPACITY, WRITERS, READERS, BLOCK>` and reset explicitly.

Each worker takes ownership of its handle. Construct the value before
`try_push`, and process it after `try_pop` returns. A panic during either
step leaves the queue’s claim and completion records consistent. Panicking
after a successful pop consumes that item, so applications that need to
retry processing must retain it themselves. A failed push returns its input
in the error. This module requires 64-bit atomic operations.
[Rust implementation](../../../rust/src/queues/mpmc.rs)

## Mojo

`MpmcQueue` creates one move-only endpoint for each configured
producer and consumer. Its factory and read callback must complete normally
once the endpoint claims a ticket. [Mojo work-sharing API](../../../mojo/README.md#share-work-among-consumers)
