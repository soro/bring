# Record-banked SPSC byte ring

`SpscByteRing` transfers variable-length records in FIFO order between one
producer and one consumer. It selects `CachedRecordBankedSpscByteRing`, which
keeps the current segment’s payload and metadata addresses in each endpoint.
Both endpoints can work directly on bytes in a single allocation. Each
successful write publishes the complete record before returning, even if the
writer then goes idle.

```cpp
#include <bring/spsc_byte_ring.hpp>
#include <cstdint>
#include <cstring>
#include <span>

int main() {
    using Ring = bring::SpscByteRing<65536, 4>;
    auto [writer, reader] = Ring::create();

    const std::uint32_t sent = 42;
    if (!writer.try_write(std::as_bytes(std::span{&sent, 1}))) return 1;

    std::uint32_t received = 0;
    if (!reader.try_consume([&](std::span<const std::byte> bytes) noexcept {
        if (bytes.size() == sizeof(received))
            std::memcpy(&received, bytes.data(), sizeof(received));
    })) return 1;

    return received == sent ? 0 : 1;
}
```

Both endpoints are move-only. Synchronize a transfer to another thread while
the endpoint is idle. To copy an existing record, pass a
`std::span<const std::byte>` to `writer.try_write`. The source must stay
readable and stable through the call and disjoint from the destination payload.
A successful write copies the complete record, including an empty record for
an empty span. An oversized record or a full ring returns `false` before copying.

Use `writer.try_write(size, fill)` to generate a record directly in the ring.
A callback must be nonthrowing and keep its span within the call. The fill
callback initializes all `size` bytes and returns `void`. Reentering, moving, or
destroying the active endpoint during the callback violates the borrow.
An unsuccessful call returns `false` without invoking the callback. The caller
chooses when to retry.

### Retrying a byte write

Check a dynamic payload length once before entering a retry loop. An oversized
record can never fit, even if the reader drains the ring. This example lets
the application cancel a send while the writer waits for space.

```cpp
#include <bring/spsc_byte_ring.hpp>
#include <cstddef>
#include <span>
#include <stop_token>
#include <thread>

using Feed = bring::SpscByteRing<65536, 4>;

bool send(Feed::Writer& writer, std::span<const std::byte> payload,
          std::stop_token stop) {
    if (payload.size() > Feed::max_record_size) return false;
    while (!writer.try_write(payload)) {
        if (stop.stop_requested()) return false;
        std::this_thread::yield();
    }
    return true;
}
```

## Where the reader looks

Each frame consists of a four-byte length immediately followed by its payload.
Frames occupy consecutive bytes within a segment, with no alignment padding.
Payloads can start at unaligned addresses. Zero-length frames consume four bytes.

Both endpoints count records from zero at each segment start. With the defaults,
records 0–7 use bank 0, records 8–15 use bank 1, and records 64–71 use bank 0
again. A bank occupies one 64-byte cache line. After filling a frame, the writer
release-stores its **ending byte offset** into the bank selected by its **record
number**. The reader knows where to look before reading the length. An acquire
of that bank lets it parse all frames through the observed end using its private
offset. The reader and writer can therefore refresh different cache lines even
inside the same segment. They can still meet at the same bank.

## Segment reuse and capacity

The first two template arguments specify the capacity in bytes and the segment
count. By default, the writer changes banks every eight records and cycles
through eight banks per segment. The optional third argument groups these
settings so both address policies can share a configuration.

```cpp
constexpr bring::RecordBanking banking{.records_per_bank = 4, .bank_count = 8};
using Computed = bring::RecordBankedSpscByteRing<65536, 4, banking>;
using Cached = bring::CachedRecordBankedSpscByteRing<65536, 4, banking>;
```

Both banking values and the segment count must be powers of two. The ring has
at least two equal segments and each must hold at least a length field. The
largest accepted payload is `Ring::max_record_size`, or
`Ring::segment_size - 4`. A larger request returns `false` immediately.
Each segment must be smaller than `UINT32_MAX` bytes.

A frame can exactly fill a segment. If the *next* frame will not fit, the
writer needs a reusable successor. Once it has one, it clears the successor's
publication state and seals the current segment by publishing its final used
length. The reader can acquire that length to consume the remaining frames and
skip unused tail bytes. A 4 KiB segment, for instance, holds just one 2,052-byte
encoded frame. That limits useful backlog even with plenty of allocated bytes.

After the final callback in a segment, the reader's **next consume attempt**
can follow the seal and return the entire segment to the writer. An idle reader
can thus withhold space. The writer caches the reader's released segment number
and reloads it only when its known capacity runs out. With four segments and
eight banks, the banks occupy 2 KiB, in addition to the seal words, reader
position, endpoint state and payload allocation.

## Caching the current segment

`RecordBankedSpscByteRing` computes the addresses of the current segment's
bytes and publication metadata from its segment number.
`SpscByteRing` (also named `CachedRecordBankedSpscByteRing`) keeps those two pointers
in each endpoint. The writer updates its pointers when it opens a successor
and the reader updates its own when it crosses a seal. Both types use the same
frame format, bank sequence, release stores, and segment reuse protocol.

In the C++ four-byte benchmark, the cached writer retired eight fewer
instructions per record. With each reader padded to its own writer’s
instruction count plus one, caching improved median paired throughput by
3.9% on both CPU placements. The computed-address variant led with unpadded
readers on that trace. Mixed and 508-byte payloads showed no consistent gain
from caching. [Segment-base measurements](https://github.com/soro/bring/blob/2965b5064063703e2e312ee8b3b671676fc28750/docs/benchmarks/results/2026-11-20-spsc-byte-cached/README.md) · [Aeron and Quill comparison](https://github.com/soro/bring/blob/2965b5064063703e2e312ee8b3b671676fc28750/docs/benchmarks/results/2026-11-20-spsc-byte-external/README.md)

Both address policies share coverage for empty records, exact-fit records,
segment reuse and ordered delivery. [Correctness tests](../../../cpp/tests/buffers/spsc/test_spsc_byte_ring.cpp)

## Rust

`bring::buffers::spsc` provides both address policies with the same framing
and defaults. The optional third argument is a `RecordBanking` type. Use
`WriterOf` and `ReaderOf` to name the endpoints of a configured ring.

```rust
use bring::{ReaderOf, WriterOf};
use bring::buffers::spsc::{RecordBanking, SpscByteRing};

type Feed = SpscByteRing<65536, 4, RecordBanking<4, 8>>;
let (mut writer, mut reader): (WriterOf<Feed>, ReaderOf<Feed>) = Feed::create();
assert!(writer.try_write(b"tick"));
assert!(reader.try_consume(|record| assert_eq!(record, b"tick")));
```

Use `try_write(&[u8])` to copy a record or `try_write_with(len, |out| …)` to fill
it in place. The arena is initialized on creation, and reused bytes can contain
earlier payloads. Fill the complete slice. `try_consume` lends the reader a
slice until its callback returns. If a callback panics, the producer leaves the
new record unpublished or the reader leaves the current record available.
[Rust implementation](../../../rust/src/buffers/spsc.rs)

## Mojo

Import `SpscByteRing` from `bring.buffers` for the cached default.
`RecordBankedSpscByteRing` computes segment addresses. Both expose scoped
byte spans and use the same packed record format.
[Mojo usage](../../../mojo/README.md)
