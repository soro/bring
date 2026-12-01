# Bring

Bring provides bounded queues for fixed-size values and ring buffers for
variable-length records. The queues track which ranges of the ring are ready
to read or safe to reuse. An endpoint that knows its range can work through
several items before it needs to poll a cache line another core is updating.

## Choose a queue or buffer

| Who needs each item? | Fixed-size values | Variable-length records |
| --- | --- | --- |
| One writer sends to one reader (SPSC) | [`SpscQueue` or `BankedSpscQueue`](docs/queues/spsc/README.md) | [`RecordBankedSpscByteRing` or `CachedRecordBankedSpscByteRing`](docs/buffers/spsc/README.md) |
| One writer sends to every current subscriber (SPMC broadcast) | [`SpmcBroadcastQueue`](docs/queues/spmc/README.md) | [`SizeWeightedSpmcByteRing` or `InlineHeaderSpmcByteRing`](docs/buffers/spmc/README.md) |
| Multiple writers share work among readers, one reader per item (MPMC) | [`MpmcQueue`](docs/queues/mpmc/README.md) | — |

C++23, Rust and Mojo provide all three delivery models. The experimental
OxCaml package provides typed SPSC and broadcast queues.

## Use Bring in an application

Each language directory is a standalone package. Its README covers installation,
examples and the API reference.

| Language guide | How to depend on Bring |
| --- | --- |
| [C++23](cpp/README.md) | Vendor the header-only `cpp/` directory or install its CMake package. With an installation, use `find_package(bring CONFIG REQUIRED)` and link `bring::bring`. [Buck2 integration](cpp/README.md#buck2) |
| [Rust](rust/README.md) | In `Cargo.toml`, add `bring-queues = { path = "vendor/bring/rust" }` under `[dependencies]`, or use a pinned Git revision. The crate name in Rust code is `bring`. |
| [Mojo](mojo/README.md) | Add the checkout’s `mojo/` directory to the import path with `-I`, or install `bring` from a locally built Conda channel. Import queues with `from bring.queues import SpscQueue`. |
| [OxCaml](oxcaml/README.md) | From the checkout, run `opam pin add bring . --subpath oxcaml` in an OxCaml switch and add `(libraries bring)` to your Dune target. |

For example, a C++ SPSC queue with room for 1,024 integers returns a writer
and a reader. In a threaded application, give each endpoint to its worker.

```cpp
#include <bring/spsc_queue.hpp>

int main() {
    auto [writer, reader] = bring::SpscQueue<int, 1024>::create();
    if (!writer.try_write(42)) return 1;

    int value;
    if (!reader.try_read(value)) return 1;
    return value == 42 ? 0 : 1;
}
```

The caller chooses when to retry an operation that cannot make progress. Byte
rings also have a maximum record size because each record must fit in one
segment. Check that limit before retrying a failed write. A byte-ring writer
can fill the record directly in its final storage, and a reader can borrow
those bytes for the duration of its callback.

## How publication and reclamation work

A ring uses the same storage on every lap. **Publication** tells readers which
items are ready. **Reclamation** tells writers which slots can be overwritten.
Tracking these separately lets the two sides share progress at different rates.

**One writer, one reader.** `SpscQueue` publishes the exact end after each
successful write. With multi-item publication blocks, it also updates a second
cursor on a separate cache line whenever it completes a block. A reader checks
that less frequently written line first. If it finds a completed block of eight
unread items, it can consume all eight without sampling publication again. If
the block cursor shows no new items, the reader checks the exact cursor. Even
a writer that stops mid-block has published its last item. The reader returns
space a segment at a time, saving a shared store on each intervening read.
`BankedSpscQueue` rotates publication among up to eight cache lines, so a
reader behind the writer can poll a different line. [SPSC design](docs/queues/spsc/README.md)

**One writer, many subscribers.** `SpmcBroadcastQueue` uses the same two-tier
publication scheme. Each subscriber joins at the committed tail and pins the
segment it is reading. The writer checks the segment’s pin count when it needs
to reuse that storage. This avoids scanning a list of readers, and it means a
slow subscriber can hold up the writer. [Broadcast design](docs/queues/spmc/README.md)

**Multiple writers and readers.** Each producer claims a ticket and sets a bit
after filling its slot. A reader can discover a consecutive range of ready
tickets from those bits, then claim one ticket per item. If ticket 12 is
still being filled, a consumer trying to claim it gets an unavailable result
even if ticket 13 is ready. This preserves FIFO claim order across producers.
Readers set completion bits of their own so producers know when slots are
reusable. Before the ticket counters run out, `MpmcQueue` switches to a fresh
pair of cursors. A thread paused on the old pair cannot accidentally claim a
ticket in the new one. `ManualResetMpmcQueue` lets the application drain the
queue and schedule the reset itself. [MPMC design](docs/queues/mpmc/README.md) · [Manual reset](docs/queues/mpmc/masked.md)

**Variable-length records.** The SPSC byte rings select a publication bank by
record number and store the ending byte offset there. A reader can walk the
records up to that offset after one publication load. The cached SPSC variant
keeps the current segment’s base address in each endpoint. For broadcast,
the size-weighted ring changes banks more often for large records. The inline-header ring
publishes each record through its own header, so the reader finds both
readiness and length where it is about to read the payload.
[SPSC byte rings](docs/buffers/spsc/README.md) · [Broadcast byte rings](docs/buffers/spmc/README.md)

## Benchmarks and verification

The separate benchmark repository contains comparison workloads, instruction
probes and recorded results. Compare runs with the same payload size and
reader work. A reader that catches the writer can spend much of its time
polling the cache line the writer is updating. [Benchmark repository](https://github.com/soro/bring-benchmarks) · [Comparison results](https://github.com/soro/bring-benchmarks/blob/main/docs/results/README.md)

The banked SPSC proof models publication and segment reclamation under
release/acquire ordering. It establishes safe slot reuse and shows that the
items copied by the modeled reader form a FIFO prefix of the writer’s input.
Rust Loom tests also explore concurrent executions of the typed SPSC and
broadcast queues. [Proofs and scope](proofs/README.md) · [Loom tests](rust/README.md#loom-model-tests)

A bounded model checks MPMC cursor rotation, including whether a paused
endpoint can claim a ticket after its original epoch ends.
[MPMC rollover checks](docs/queues/mpmc/masked.md#what-was-checked)

## License

Bring’s original code, documentation, tests and proofs are available under
either the MIT License or the Apache License, Version 2.0. [License terms](LICENSE)
