# Broadcasting variable-length records

One writer fills a record in place. Every subscribed reader can borrow those
same bytes, in order, at its own pace. Each successful write publishes one
complete record, even if the writer then goes idle. A slow subscriber can
eventually stop the writer.

| Choose | Frame layout | How a reader discovers available records |
| --- | --- | --- |
| [`SizeWeightedSpmcByteRing`](../../../cpp/implementations/include/bring/buffers/spmc/size_weighted_spmc_byte_ring.hpp) | A four-byte length immediately followed by payload, packed at byte granularity | Acquires a byte end from one of eight banks, then walks records up to that end |
| [`InlineHeaderSpmcByteRing`](../../../cpp/implementations/include/bring/buffers/spmc/inline_header_spmc_byte_ring.hpp) | A four-byte aligned header, payload, and zero to three alignment bytes | Acquires the length directly from the next header |

Inline led every four-byte workload and every unpadded mixed-size workload in
the six-policy comparison on a Ryzen 7 6800H. Size-weighted banking led every
508-byte and mixed-size workload with readers padded to their own writer's
instruction count plus one. These measurements used one, two and four
subscribers. [Measurements and client workloads](../../benchmarks/results/2026-11-21-spmc-byte-publication/README.md)

## API and ownership

```cpp
#include <bring/buffers/spmc/size_weighted_spmc_byte_ring.hpp>
#include <cstddef>
#include <span>

int main() {
    using Ring = bring::SizeWeightedSpmcByteRing<1 << 20, 4>;
    auto [writer, subscriptions] = Ring::create();
    auto reader = subscriptions.try_subscribe();
    if (!reader) return 1;

    if (!writer.try_write(1, [](std::span<std::byte> out) noexcept {
        out.front() = std::byte{42};
    })) return 1;

    std::byte value{};
    bool received = reader->try_consume([&](std::span<const std::byte> in) noexcept {
        value = in.front();
    });
    return received && value == std::byte{42} ? 0 : 1;
}
```

Both types take `CapacityBytes` and `SegmentCount` and expose the same endpoint
API. Capacity divides evenly into a power-of-two number of segments, with at
least two segments. Each segment holds between four and `UINT32_MAX - 1`
logical bytes. A record must fit in one segment, so the largest accepted
payload is `Ring::max_record_size`, or `CapacityBytes / SegmentCount - 4`.
A zero-length payload is valid.

The writer and each reader are move-only. An endpoint belongs to one thread at
a time. Fill every payload byte and keep the borrow within the nonthrowing
callback. Operations on the same endpoint, including moving or resetting it,
must wait until its callback returns. An oversized write or a blocked segment
transition returns false before calling the fill function. The caller controls
retries.

Copies of the subscription handle may register readers concurrently. A
successful subscriber starts at a committed frame boundary observed during its
call. Registration can return an empty optional during a race. Resetting or
dropping a reader releases its pin. A reader can drain published records after
the writer exits.

## Size-weighted banking

Each segment has eight publication banks on separate cache lines. The writer
and each reader track a private counter starting at zero for that segment.
They select the bank with `(counter / 8) % 8`, then advance the counter by
one for an encoded frame smaller than 128 bytes and by four for a larger
frame or one of exactly 128 bytes. The four-byte header counts toward that
threshold. A stream of four-byte payloads uses each bank for eight records.
A stream of 508-byte payloads switches banks every two records.

After filling a record, the writer release-stores its ending offset to the
selected bank. It publishes every record. An acquired end certifies the whole
preceding byte range, so a reader can consume several records before polling
again. If the bank has no newer record, the reader checks the segment's
separate seal. A late subscriber first pins the active segment, acquires its
largest published end across the banks, and walks the frame lengths to recover
the counter at that end.

## Inline headers

The writer fills the payload, clears the following header, then release-stores
the current payload length plus one into the current header. A reader
acquire-loads that word. Zero means the tail is empty, one publishes a
zero-length record, and `UINT32_MAX` seals the segment. Initializing the next
header before exposing the current frame keeps stale bytes from a previous
use of the segment out of the reader's path.

A guard word beyond each segment's logical capacity holds the next header
after an exact fit. In the four-segment, 1 MiB configuration, the guard and
alignment add 64 bytes per segment. Frame alignment adds no bytes for
four-byte or 508-byte payloads and adds 18 bytes per 16 records on the
measured mixed-size trace. A new subscriber pins the active segment and
follows acquired frame headers until it encounters the live tail or seal.

## Segment reuse

1. A reader holds its segment pin throughout each callback. When the next
   record will not fit, the writer acquire-checks that the successor is closed
   and has zero pins. A failed check leaves the current segment open.
2. The writer closes admission on the current segment, initializes the
   successor's publication state, opens admission there, and release-publishes
   the current segment's seal.
3. A reader at the seal takes a pin on the successor before releasing its old
   pin. This ordering prevents the writer from lapping a paused reader during
   handoff. The writer acquires the released pins before reusing payload bytes.

A reader that consumes the final record and goes idle still holds its pin.
Its next consume attempt can follow the seal, or it can unsubscribe. An exact
fit alone does not trigger rollover. [Rollover and subscription tests](../../../cpp/tests/buffers/spmc/test_spmc_byte_ring.cpp)

## Running the comparison

Build `spmc_byte_compare` with `BRING_BUILD_BENCHMARKS=ON`. The runner
uses `adapt128` for size-weighted banking and `inline` for inline headers.
To measure zero padding alongside writer+1, generate a calibration for the
actual executable on the measurement host. The Linux x86-64 calibrator uses
a user-mode retired-instruction counter and traces its own child process.
Choose CPU numbers from distinct physical cores on your machine.

```sh
bench=build/clang-mold-release/cpp/benchmarks/spmc_byte_compare
runners=cpp/benchmarks/buffers/spmc
python3 "$runners/calibrate_spmc_byte_padding.py" --binary "$bench" \
  --cpus 2,4 --policies adapt128 inline --output /tmp/bring-broadcast-padding.json
python3 "$runners/run_spmc_byte_comparison.py" --binary "$bench" \
  --cpus 2,4,6,8,10 --policies adapt128 inline \
  --calibration /tmp/bring-broadcast-padding.json --output /tmp/bring-broadcast.jsonl
```

For an unpadded comparison, pass `--reader-padding 0` to the runner. With
the optional Firedancer adapter enabled, include `tango` in the policy list
for both calibration and timing. [Tango build configuration](../../benchmarks/results/2026-11-21-spmc-byte-tango/README.md#reproduce)

## Earlier designs

Commit `4cd424c` preserves the two-tier, fixed-record, in-bank seal and
folded-offset policies and the measurements that compared them. The original
broadcast byte ring remains available for future work under
[`buffers/spmc/legacy`](../../../cpp/implementations/include/bring/buffers/spmc/legacy/optimized_broadcast_buffer.hpp).
Its [reuse and registration notes](../../queues/spmc/README.md#what-was-unsafe-in-the-earlier-experiments)
explain why the retained buffers use the pin protocol above.
