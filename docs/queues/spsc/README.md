# SPSC queue implementation notes

`#include <bring/queues/spsc/spsc_queue.hpp>` provides two bounded queues with the same
single-producer, single-consumer endpoint API. Choose the publication scheme by type.

| Queue | Individual header | Shared publication metadata |
| --- | --- | --- |
| `bring::SpscQueue` (also `bring::TwoTierSpscQueue`) | [spsc_queue.hpp](../../../cpp/include/bring/queues/spsc/spsc_queue.hpp) | One line for the exact end, plus a completed-block line when the block has more than one item |
| `bring::BankedSpscQueue` | [banked_spsc_queue.hpp](../../../cpp/include/bring/queues/spsc/banked_spsc_queue.hpp) | One cache line per bank, up to eight banks |

Both queues use a separate cache line for reader reclamation. Earlier C++ and
Rust versions selected banked publication for `SpscQueue`. Use
`BankedSpscQueue` explicitly to keep that policy.

## API and ownership

`SpscQueue<T, Capacity>::create()` returns two move-only, cache-aligned
endpoints by value. There are no public constructors or accessors for making more
participants. Each endpoint can be transferred between threads when idle, but only
one thread may operate on a given endpoint at a time. Moving requires the usual
external synchronization between those threads. Do not operate on moved-from
endpoints.

Pass the same compile-time options to either queue when comparing publication schemes.

```cpp
constexpr bring::QueueOptions options{.reclamation_segments = 2, .publication_block = 8};
using Banked = bring::BankedSpscQueue<int, 1024, options>;
using TwoTier = bring::TwoTierSpscQueue<int, 1024, options>;
```

Capacity is a power of two of at least two items. The default segment count
is four, or two for a two-slot queue. The default publication block contains
64 items or one reclamation segment, whichever is smaller. Zero in either
field selects its default. Both effective sizes must be powers of two.
Code using the former positional tuning arguments must migrate to named
options. Rebuild translation units that exchange endpoints together.

The endpoints share one allocation holding metadata and payload. The shared
ownership count changes during creation, moves that replace an existing endpoint,
and destruction; queue operations do not copy ownership pointers or increment
reference counts. Dropping an endpoint is not a close signal. The surviving
endpoint can exhaust available data/space and keep returning false.

| Operation | Result |
| --- | --- |
| `writer.try_emplace(args...)` | Constructs one item; false when cached/reloaded capacity is exhausted. Requires a nonthrowing constructor. |
| `writer.try_write(value)` | Copy-constructs one item in its slot. Returns false when full. |
| `writer.write_batch(span<const T>)` | Copies an accepted prefix with `memcpy` and returns its length. |
| `writer.produce_batch(max_count, callback)` | Gives a writable span to a nonthrowing callback that initializes every element and returns `void`. The writer publishes the entire span and returns its length. |
| `writer.produce_up_to(max_count, callback)` | Offers a contiguous span. The callback initializes a prefix and returns its length as an integral type other than `bool`. The writer publishes that prefix and returns the count. |
| `reader.try_read(value)` | Assigns one live item to an existing object; false when empty. Requires trivial, nonthrowing copy assignment. |
| `reader.try_consume(callback)` | Borrows one const item for a nonthrowing callback. |
| `reader.consume_batch(max_count, callback)` | Lends a contiguous const span to a nonthrowing callback returning `void`, then consumes the whole span and returns its length. |
| `reader.release()` | Publishes a completed reclamation segment without requesting another item. |

Each batch is bounded by available capacity/acquired data, the requested size,
and the physical end of the ring. It can cross logical publication blocks and
reader segments. Call again for the remainder after a short batch or ring wrap.
Every accepted write is published
before its call returns, including a short final batch. There is no hidden
producer flush requirement. Zero-length batch requests do nothing and invoke no
callback; use `release()` to release a completed reader segment explicitly.

A borrowed reference, pointer, or span expires when its callback returns. Wait
until the callback or payload constructor returns before using, moving, or
destroying its endpoint. A callback may use the opposite endpoint subject to
that endpoint's thread confinement.

### Copying payloads

All payloads must be unqualified, non-array object types with trivial destructors.
`try_emplace` also supports types that are not implicit-lifetime types.
`try_write` requires trivial, nonthrowing copy construction. An implicitly
copied union uses its object representation. For a union source whose storage
overlaps a neighboring member, use `try_emplace` with a constructor that
initializes the active member explicitly.

`try_read(destination)` assigns to an existing object. Implicit copy assignment
of a union copies its whole object representation. If the destination is a union
whose storage overlaps another live member, that assignment can also write
bytes belonging to its neighbor. This can occur with a `[[no_unique_address]]`
union member. Use `try_consume` and copy the active member explicitly in that
case. `try_consume` also accepts payloads that lack trivial, nonthrowing copy
assignment. [C++23 union assignment](https://timsong-cpp.github.io/cppwp/n4950/class.copy.assign#13)

`write_batch` requires trivial copyability and trivial copy construction.
Supply a contiguous span of live, initialized `T` objects. Keep the source
bytes readable and stable throughout the call, with storage disjoint from the
ring. Base subobjects and members declared `[[no_unique_address]]` are excluded,
including when the span has one element.

`produce_batch` requires trivial default construction and starts element
lifetimes by default-initialization without zero-filling. The same
requirements apply to `produce_up_to`. Use it for a source such as a packet
receive burst that can return fewer descriptors than requested. If the callback
returns zero or a count larger than the offered span, the writer publishes
nothing and returns zero. The callback is skipped when no space is offered.

## Layout and ordinary operations

`QueueOptions::cache_line_size` defaults to 64 bytes. This avoids
compiler-tuning-dependent public layouts. Use a consistent configuration across
translation units. A machine with a larger coherence line needs a matching value
for the stated isolation guarantees; 128 is supported.

Each publication counter occupies its own line. The reclamation counter occupies
a different line. Both endpoint objects have line-sized alignment and sizes that
are multiples of that alignment, including when adjacent in the returned pair.
Writer positions and cached permission are stored in the writer endpoint. Reader
positions and cached bounds are stored in the reader endpoint.

The payload is one contiguous array, with its base aligned to
`max(cache_line_size, alignof(T))`. It occupies exactly `Capacity * sizeof(T)` bytes,
regardless of publication block size. There is no padding between elements or
logical blocks. Adjacent 64-byte records on a 64-byte configuration do not
straddle lines; smaller or odd-sized records can share lines across logical
block boundaries. Publication blocks describe metadata updates, not storage.

One aligned byte array provides storage for an implicitly created `T[Capacity]`;
writes start element lifetimes before publishing them. This permits spans across
logical block boundaries without treating individual slot wrappers as a `T[]`.
The lifetime basis is [C++ object creation](https://eel.is/c++draft/intro.object)
and [implicit creation by memcpy](https://eel.is/c++draft/cstring.syn).

Storage addressing is a single masked item index for every payload type.
Writer commits retain the position and state pointer in locals across payload
writes, avoiding redundant alias-induced reloads. Copy writes do not call
`start_lifetime_as`. No explicit force-inline/no-inline directives are imposed.

On its ordinary successful path the writer checks a private cached limit, writes
the payload, advances its private position, and publishes. It acquires the
reclamation cursor only when that cached permission is exhausted. The reader
checks one private limit combining acquired publication and the end of its current
reclamation segment. While below that limit, it needs no shared control load.
It retains the farther acquired publication frontier across segment transitions.

## Reclamation and memory ordering

Let `N = Capacity` and `S = Capacity / reclamation_segments`. The reader releases a
completed segment on its next read operation, even if that operation finds the
queue empty. It can also call `release()` when it stops at a segment boundary.
A batch read can cross several segments; after its callback returns, it releases
all completed segments with one store and recomputes the single-item cached limit.
The reader's private `pos_` identifies the next item it will read. Its shared
`State::reclaimed` cursor is the exclusive end of the consumed prefix it has
released for reuse. The release store follows all callback reads of that prefix.
After acquiring this cursor the writer can write up to, but excluding, logical
position `reclaimed + N`. For example, after three reads from a full 16-slot
ring with four-item segments, the private position is 3 and the shared cursor is
still 0. After the fourth scalar read, the next read attempt or an explicit
`release()` can publish 4 and give the writer four slots.

There are no reader pin counts, atomic read-modify-write operations, or producer
writes to reclamation state. Single-item flow uses one reader release
store per `S` consumed items; a batch can combine several such releases. Partly
consumed segments stay protected. A successful single-item consume followed by
no further reader calls can leave a completed segment
unreleased; this deliberately avoids an extra boundary check after every item.
Capacity is physically `N`, with up to `S` already consumed slots withheld between
reclamation publications. The reader's explicit `release()` releases only a whole
completed segment, not a partly consumed one.

The writer release-publishes after initializing payload. An acquire observation
of a published prefix makes those elements readable. Reclamation independently
orders completed reads before reuse. Acquire/release is retained even where it
compiles to ordinary loads/stores on x86. Cache-line isolation does not replace
these ordering requirements, and payload lines can still be shared when the
reader catches the producer, including across logical publication boundaries.

Positions use unsigned modular arithmetic. Capacity must be below half the
counter range, and all geometric parameters are powers of two. The reader
accepts an observed publication end only when its forward modular distance
from the read position is in `1..N`.
The public queue uses `std::size_t` positions. Tests also instantiate the
implementation with 8-bit positions to exercise repeated rollover.

## Banked publication

Publication uses a fixed array of cache-line-separated counters. The queue
derives its bank count as `min(8, Capacity / publication_block)` at compile time.

Each single-item write release-stores its new position into
`(begin / publication_block) & (bank_count - 1)`. When its cached range is
exhausted, the reader acquire-loads its corresponding bank. A batch stores its
full end position once per distinct touched bank, after initializing all payload.
Updating the touched banks also keeps a stale publication from appearing to be
a valid forward position after counter rollover.
Logical block boundaries do not limit the accepted span.

With eight banks and 64-byte cache lines, publication metadata occupies 512 bytes,
plus a separate 64-byte reclamation line. This footprint stays fixed as capacity
or logical block size changes. Smaller queues default to fewer banks if they
contain fewer than eight logical blocks. Payload storage has no per-block padding.

Banking lets a reader inspect a completed block's counter while the writer updates
another bank. Both can still access the same line inside one block or at block
separations that alias modulo the bank count. Cached reader copies may also need
invalidation when a bank is reused. A small metadata footprint limits cache
capacity pressure but does not eliminate these coherence transfers. Eight banks
balance bounded space with opportunities for isolation; the choice is not a
guarantee of optimal throughput for every workload.

## Two-tier publication

The writer release-stores the exact end on every commit. With a publication block
of one, every slot is a block boundary and the reader refills directly from that
cursor. This is the default geometry for capacities two and four.

With larger blocks, a commit that completes one or more blocks also release-stores
the last completed boundary on a separate line. For example, with
`publication_block = 8`, a batch moving
the writer from 6 to 19 publishes an exact end of 19 and a completed end of 16.

When the reader exhausts its cached range it first acquire-loads the completed
end. If that position is ahead, the reader can consume through that exclusive
end using its cached publication. Otherwise it acquire-loads the exact end,
which makes the final partial block readable even when the writer stops.
Increasing the stride reduces writes to the completed cursor but can increase
how often a nearby reader falls back to the exact cursor. Publication metadata
in C++ occupies 64 bytes at stride one and 128 bytes at larger strides when
configured for 64-byte cache lines.

## Assembly and probes

The [SPSC experiment notes](experiments.md) compare singleton publication
with a dedicated one-item implementation and record the proposed follow-up experiments.

Run the probe and assembly comparisons from the separate `bring-bench`
checkout. The standalone CMake target is `spsc_probe`, and the source for
the assembly wrappers is `cpp/queues/spsc/spsc_codegen.cpp`.

## Validation

The new suite covers one/two/eight-bank configurations,
capacity pressure, explicit and empty-read reclamation, immediate partial-block
visibility, batches spanning publication blocks and multiple reader segments,
physical ring wrap, callback publication timing, moves with pending data,
small-counter rollover, and construction of non-implicit-lifetime payloads.
The scalar copy tests cover base subobjects. Layout tests cover 64/128-byte
endpoint and array-base alignment, contiguous odd-sized and over-aligned
payloads, and the absence of inter-block padding. Threaded variants transfer
across many ring and counter wraps. The [SPSC proof guide](../../../proofs/README.md) explains the
weak-memory model of banked publication, the unsigned availability test, and
the remaining obligations for the C++ implementation.

## Rust

The Rust module `bring::queues::spsc` exposes the same two publication schemes.
`SpscQueue<T, N>` selects the two-tier scheme. Use `try_push` and `try_pop` for
single values, or `try_consume` to borrow a value in place. A failed push
returns its input. The banked Rust type reserves eight cache lines even for
small geometries where fewer banks are active. The Rust two-tier type reserves
two lines at every geometry. With a one-item block, all publications and
refills use the exact cursor.
[Rust implementation](../../../rust/src/queues/spsc.rs)

`writer.try_emplace(init)` invokes an initializer at the final slot address.
For arrays, `bring::queues::init::array_from_fn` constructs each element there.
For a partial batch, `writer.produce_up_to(max, |batch| { ... })` publishes
the elements the callback added with `batch.push` or `batch.emplace`. A
synchronous foreign writer can fill `batch.spare_capacity_mut()` and report
the initialized prefix with `unsafe { batch.advance(count) }`. The callback's
unwritten suffix remains available for the next write. A panic leaves the
whole batch unpublished. [Batch API](../../../rust/src/queues/write_batch.rs)

## Mojo

The Mojo factory `SpscQueue` selects `TwoTierSpscQueue`. It shares its
placement, partial-batch and borrow APIs with `BankedSpscQueue`. Both use
wrapping unsigned cursors.
`reader.consume_batch(maximum, callback)` lends one contiguous published prefix
as an immutable span and returns its length. The borrow can cross reclamation
segments and ends at or before physical wrap. After the callback, one release
store returns all segments completed by the batch. The factory selects the
publication policy at compile time. [Mojo usage](../../../mojo/README.md)

## OxCaml

`Bring.Spsc_queue` uses two-tier publication for both ordinary values and
generated inline-record adapters. [OxCaml usage](../../../oxcaml/README.md)
