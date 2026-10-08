# SPSC queue implementation notes

The new implementation is `cpp/implementations/include/bring/spsc_queue.hpp`.
The earlier implementations live in `experimental/` and are unchanged. This is an
SPSC queue: reclamation relies on exactly one reader and must be redesigned before
using it as SPMC or broadcast.

## API and ownership

`SpscQueue<T, Capacity, ReaderSegments, PublicationBlock, PublicationBanks,
CacheLine, Counter>::create()` returns two move-only, cache-aligned
endpoints by value. There are no public constructors or accessors for making more
participants. Each endpoint can be transferred between threads when idle, but only
one thread may operate on a given endpoint at a time. Moving requires the usual
external synchronization between those threads. Do not operate on moved-from
endpoints.

The endpoints share one allocation holding metadata and payload. The shared
ownership count changes during creation, moves that replace an existing endpoint,
and destruction; queue operations do not copy ownership pointers or increment
reference counts. Dropping an endpoint is not a close signal. The surviving
endpoint can exhaust available data/space and keep returning false.

| Operation | Result |
| --- | --- |
| `writer.try_emplace(args...)` | Constructs one item; false when cached/reloaded capacity is exhausted. Requires a nonthrowing constructor. |
| `writer.try_write(value)` | Copies one item with `memcpy`; false when full. |
| `writer.write_batch(span<const T>)` | Copies an accepted prefix; returns its length. |
| `writer.produce_batch(max_count, callback)` | Gives a writable span to a nonthrowing callback, then publishes it. The callback initializes every element. |
| `reader.try_read(value)` | Copies one live item into an existing object; false when empty. |
| `reader.try_consume(callback)` | Borrows one const item for a nonthrowing callback. |
| `reader.consume_batch(max_count, callback)` | Borrows a contiguous const span; returns its length. |
| `reader.release()` | Publishes a completed reclamation segment without requesting another item. |

Each batch is bounded by available capacity/acquired data, the requested size,
and the physical end of the ring. It can cross logical publication blocks and
reader segments. Call again for the remainder after a short batch or ring wrap.
Every accepted write is published
before its call returns, including a short final batch. There is no hidden
producer flush requirement. Zero-length batch requests do nothing and invoke no
callback; use `release()` to release a completed reader segment explicitly.

A borrowed reference or span expires when its callback returns. Do not retain it,
reenter the same endpoint, or move/destroy that endpoint during the callback.
Debug builds detect overlapping operations and moves; release builds add no
borrow-tracking instructions. The API cannot prevent a C++ callback from leaking
a pointer. Calling the opposite endpoint from a callback is supported, subject
to each endpoint's thread confinement.

All payloads must be unqualified, non-array object types with trivial destructors.
`try_emplace` also supports types that are not implicit-lifetime types. Byte-copy
writes additionally require a trivial copy constructor and trivial copyability;
trivial copyability alone admits assignment-only types whose lifetimes cannot be
started this way. `produce_batch` requires trivial default construction and starts
element lifetimes by default-initialization without zero-filling. Read-copy only
copies into an already live object. Copy source and destination must not overlap.

## Layout and ordinary operations

`CacheLine` is an explicit template argument, defaulting to 64 bytes. This avoids
compiler-tuning-dependent public layouts. Use a consistent configuration across
translation units. A machine with a larger coherence line needs a matching value
for the stated isolation guarantees; 128 is supported.

Each publication counter occupies its own line. The reclamation counter occupies
a different line. Both endpoint objects have line-sized alignment and sizes that
are multiples of that alignment, including when adjacent in the returned pair.
Writer positions and cached permission are stored in the writer endpoint. Reader
positions and cached bounds are stored in the reader endpoint.

The payload is one contiguous array, with its base aligned to
`max(CacheLine, alignof(T))`. It occupies exactly `Capacity * sizeof(T)` bytes,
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

Let `N = Capacity` and `S = Capacity / ReaderSegments`. The reader releases a
completed segment on its next read operation, even if that operation finds the
queue empty. It can also call `release()` when it stops at a segment boundary.
A batch read can cross several segments; after its callback returns, it releases
all completed segments with one store and recomputes the single-item cached limit.
The release store follows all callback reads of the released segments. A producer acquire
load of that cursor permits reuse through `reclaimed + N`.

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
counter range, and all geometric parameters are powers of two. A bank value is
accepted only when its forward modular distance from the reader is in `1..N`;
older bank publications are treated as unavailable. A batch publishes its full
initialized prefix into every distinct bank corresponding to a touched logical
block, with at most `PublicationBanks` stores. Updating these banks also prevents
stale values from being mistaken for future positions after counter rollover.
Tests use 8-bit counters across repeated rollover, in addition to native
counters. The `Counter` parameter exists primarily for exercising that behavior;
normal use should keep `std::size_t`.

## Banked publication

Publication uses a fixed array of cache-line-separated counters. The default is
eight banks when capacity permits it, with a logical publication block of
`min(64, Capacity / ReaderSegments)`. The bank count and block size remain
compile-time geometry parameters; there is no publication-policy selector.

Each single-item write release-stores its new position into
`(begin / PublicationBlock) & (PublicationBanks - 1)`. When its cached range is
exhausted, the reader acquire-loads its corresponding bank. A batch stores its
full end position once per distinct touched bank, after initializing all payload.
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

## Assembly and probes

Build the standalone probe with `BRING_BUILD_BENCHMARKS=ON`. For generated
assembly, from the repository root:

```sh
clang++ -std=c++23 -O3 -DNDEBUG -march=native -Icpp/implementations/include \
  -S -masm=intel cpp/benchmarks/spsc_codegen.cpp -o /tmp/bring-clang.s
g++ -std=c++23 -O3 -DNDEBUG -march=native -Icpp/implementations/include \
  -S -masm=intel cpp/benchmarks/spsc_codegen.cpp -o /tmp/bring-gcc.s
```

The two `spsc_write` / `spsc_read` entry points use 64-byte payloads, capacity
16384, four reader segments, four-item publication blocks, and eight banks. Reads
sum all eight words rather than merely presenting the compiler with a payload
address. Inspect callees as well as wrappers: a compiler can outline a callback
instantiation. Generated instruction counts depend on the caller and target.

On the local Clang 22.1.8 x86-64 build, the ordinary successful standalone write
path has 20 instructions. This count includes branch instructions, `vzeroupper`,
and `ret`; it excludes the capacity refresh path. It is an instruction count,
not a micro-op count or a latency prediction.
The stores are ordinary x86 stores; these entry points contain no locked RMW,
pause instruction, or lifetime-helper call. GCC output was inspected separately;
these numeric counts describe only the stated Clang build.

```sh
# Deterministic queue work, without inter-core coherence effects:
perf stat -e instructions:u,cycles:u,branches:u \
  ./build/clang-mold-release/cpp/benchmarks/spsc_probe --items 10000000

# Correctness/transfer workload; all accepted items are drained and checked:
./build/clang-mold-release/cpp/benchmarks/spsc_probe \
  --items 1000000 --batch 4 --threaded
```

The probe performs payload generation and full validation, so its process-wide
instruction count includes that client work. Its optional two-thread retry loops
have no pauses, sleeps, yields, or consumer-work tuning. Timing output is a
diagnostic, not evidence of a universal winning policy. The preserved comparison
programs and historical Rust results use their original, different workloads.

## Validation

The new suite covers one/two/eight-bank configurations,
capacity pressure, explicit and empty-read reclamation, immediate partial-block
visibility, batches spanning publication blocks and multiple reader segments,
physical ring wrap, callback publication timing, moves with pending data,
small-counter rollover, construction of non-implicit-lifetime payloads, and
64/128-byte endpoint and array-base alignment, including contiguous odd-sized
and over-aligned payloads. Layout tests verify the absence of inter-block padding. Debug tests
also exercise overlap assertions. Threaded variants transfer across many ring and
counter wraps. These tests and sanitizer checks exercise the implementation;
formal verification remains separate work.
