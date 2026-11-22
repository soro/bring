# Broadcasting variable-length records

One writer fills a frame in the ring. Every subscribed reader can borrow those
same bytes, in order, at its own pace. A successful write makes a complete
frame visible immediately, even if the writer then goes idle. The slowest
reader can eventually stop the writer.

```cpp
#include <bring/spmc_byte_ring.hpp>

int main() {
    using Ring = bring::RecordBankedSpmcByteRing<1 << 20, 4>;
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

Both implementations have the same endpoint API. The writer and each reader
are move-only and belong to one thread at a time. Copies of the subscription
handle may register readers concurrently. Registration can return an empty
optional during a race. A successful subscriber starts at a committed frame
boundary observed during its call. Dropping or resetting a reader releases its
pin immediately. A reader can drain published records after the writer exits.

Each frame carries a four-byte native length followed immediately by payload.
A zero-length payload uses four bytes. A frame must fit whole in one segment,
so `max_record_size` is `CapacityBytes / SegmentCount - 4`. The callback gets
a possibly unaligned span. Fill every payload byte and keep the borrow within
the nonthrowing callback. Operations on the same endpoint, including moving
or resetting it, must wait until the callback returns. When a write is too
large or the next segment is still in use, it returns false before calling the
fill function. The caller controls retries.

The public types are `TwoTierSpmcByteRing<CapacityBytes, SegmentCount, RecordsPerGroup>`
and `RecordBankedSpmcByteRing<CapacityBytes, SegmentCount, RecordsPerGroup, BankCount>`.
Segment count, group size and bank count are powers of two. Capacity divides
evenly into at least two segments, each between four and `UINT32_MAX - 1` bytes.

## Where publication traffic goes

Both variants keep the payload in one flat allocation. Each segment has its
own publication metadata. A reader caches the last acquired byte end and
parses complete records up to that end without reading shared control state.
The variants differ when the reader exhausts that cache.

| | TwoTierSpmcByteRing | RecordBankedSpmcByteRing |
| --- | --- | --- |
| Writer after a fill | Stores the byte end on the fine line every record, and on the coarse line every Kth record | Stores the byte end once, on the line selected by the record ordinal |
| Reader at its cached end | Tries the coarse line, then the fine line if needed | Tries the bank for its next record, then the seal on a miss |
| Subscriber joining the active segment | Reads the fine byte end | Takes the largest acquired bank end and walks the immutable frame headers through it to recover the next ordinal |

K defaults to eight records. Record banking uses eight banks by default, so
ordinals 0–7 share a line, 8–15 use the next line, and 64–71 return to the
first. Every published end covers the entire preceding prefix. One acquire
can authorize a reader to cross multiple bank groups. Readers that catch up
can still share the writer's line. Banking helps when the relative positions
place readers on different lines. It also uses more cache space. With four
segments, the default publication and pin metadata occupies 2,560 bytes for
banking and 768 bytes for two-tier on the tested 64-byte-line target.

A banked join can inspect one length per committed record in the active
segment. While it does so, its pin prevents the writer from lapping it.
Established readers already know their next ordinal, so they pay none of that
scan cost. This trades registration latency for one publication store per frame.

## How a segment becomes reusable

Each reader holds one pin on its current segment, including while its callback
is running. One atomic word per segment holds a pin count and a bit that
closes admission to new subscribers. Readers touch this word when joining,
leaving, or crossing a segment. Neither endpoint updates pins per frame.

1. When a frame will not fit, the writer acquire-checks that the successor is
   closed with zero pins. A failed check leaves the active segment open.
2. The writer closes admission on the old segment, clears the successor's
   publication metadata, and opens admission on the successor.
3. The writer release-publishes the old segment's final used byte end. This
   seal tells existing readers where the data ends and that the successor is
   ready. It also accounts for any unused bytes after the last frame.
4. A reader at the sealed end increments the successor's pin count before it
   drops its old pin. A writer trying to lap that reader encounters a held pin
   before it can overwrite the reader's data. Acquiring the released pins
   before reuse orders the next writes after the previous readers' borrows.

A reader that consumes the final frame and goes idle still holds its pin.
Its next consume attempt can follow the seal, or it can unsubscribe. An exact
fit alone does not trigger rollover. Segment count controls how much storage
one idle reader can hold and how often active readers transfer pins.
Publication group size controls a separate tradeoff. A smaller group changes
cache lines more often without changing the unit of reclamation.

The [tests](../cpp/tests/test_spmc_byte_ring.cpp) exercise these transitions.
The [benchmark against reliable Firedancer Tango](benchmarks/results/2026-11-21-spmc-byte-tango/README.md)
compares both publication policies under the same payload and subscriber work.
The [follow-up experiments](benchmarks/results/2026-11-21-spmc-byte-large-records/README.md)
measure the writer and reader for each implementation and trace, and vary how
readers discover a published record.

## Experimental publication policies

All three experiments preserve immediate publication, zero-copy reads, and the
same segment-pin handoff. They differ in what a caught-up reader polls.

| Policy | Where the reader looks | Layout and registration |
| --- | --- | --- |
| Seal in the next record's bank | Its usual ordinal bank. On rollover the writer sets a seal bit alongside the final byte end in that bank. A lagging reader that finds this seal can drain the entire prefix. | Saves one 64-byte seal line per segment. Joining readers still walk frame lengths to recover the ordinal. |
| Bank selected by byte offset | The bank given by `((start >> 6) ^ (start >> 10)) & 7`, where `start` is the next header's segment-local byte offset. Readers check the separate seal on a miss. | Keeps the original eight banks and packed frames. A subscriber takes the largest published bank end and can start there immediately. Some fixed frame pitches repeatedly select the same bank. |
| Publication in the frame header | The aligned four-byte header of the next record. A positive length code publishes that frame, zero means empty, and the reserved maximum value seals the segment. | Drops the publication banks. Each frame uses up to three alignment bytes. A guard word at the segment end accommodates an exact fit. A subscriber scans published headers while holding a pin. |

The inline writer clears the following header before release-storing the
current record's length plus one. That ordering lets readers distinguish a new
empty tail from old payload bytes after segment reuse. A reader acquires each
record separately. The two bank-based readers can acquire one byte end and
consume several frames from that prefix.

For the benchmark's four 256 KiB segments, the inline layout uses 256 bytes
for segment pins and 256 bytes for guard words and segment alignment. The
record-banked layout uses 2,560 bytes for pins, banks and seals. Both have a
separate registration line. Inline alignment costs no per-frame space for
4-byte or 508-byte payloads and adds 18 bytes per 16 records on the mixed trace.

The [publication comparison](benchmarks/results/2026-11-21-spmc-byte-publication/README.md)
covers throughput, fixed pitches that alias to one bank, bursty record sizes,
and delivery of the last record when the writer goes idle.
