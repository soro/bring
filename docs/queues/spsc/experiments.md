# SPSC experiments

The publication baseline for these experiments is [`BankedSpscQueue`](../../../cpp/include/bring/queues/spsc/banked_spsc_queue.hpp). [`TwoTierSpscQueue`](../../../cpp/include/bring/queues/spsc/two_tier_spsc_queue.hpp) provides the exact and completed-block cursors for comparison. Both queues keep the ring contiguous and make every successful single write visible, even if the writer stops halfway through a publication block. The proposals below are independent.

## What a single banked write costs

The banked queue selects one of up to eight publication cursors by logical block. A reader behind the writer can therefore refresh from a different cache line. Readers in the same block, or in blocks mapping to the same bank, can still contend with the writer.

Both single-item write APIs call `commit(state, begin, 1)`. For one item the range touches exactly one bank, including the **last** item of a block. The writer updates the bank for the item just written. Its release-store of `begin + 1` certifies the initialized prefix. A batch can touch several banks and stores its full end into each distinct one.

The reader release-stores its completed read position after consuming a segment. The writer loads it only when its private capacity limit runs out. On a cached single read, one private limit check covers both publication and the next reclamation boundary.

To isolate the cost of the shared batch helper, we compared the current header with a temporary copy that directly advanced the private position and stored to one bank in `try_write` and `try_emplace`. With GCC 16.2.1 and Clang 22.1.8 on x86-64 (`-O3 -DNDEBUG`, 64-byte payload, 16,384 slots, four reclamation segments, eight banks), the retrying scalar write loops had identical machine code for publication blocks of 4 and 64 items. Neither compiler emitted the batch loop in a scalar write. The one difference in the standalone writers was an extra move in GCC's hand-specialized four-item-block `try_emplace` wrapper. For earlier counts that distinguish queue instructions from payload and caller work, see the [writer assembly review](https://github.com/soro/bring/blob/2965b5064063703e2e312ee8b3b671676fc28750/docs/benchmarks/results/2026-10-12-spsc-writer-review/summary.json).

## Candidates

1. **Retain the cached limit after a short batch read.** `Reader::limit_` is the earlier of the acquired publication end and the next reclamation boundary in forward sequence order. A batch ending before that boundary changes neither end. Move the final limit calculation into the existing segment-crossing branch. Check batches ending just before, exactly at, and across a boundary, including counter rollover. The expected saving is private arithmetic and a store on short batches.

2. **Offer explicit partial reclamation in SPSC.** With 16 slots and four segments, a reader that consumes three items from a full ring can go idle with all three still withheld from the writer. A separate `flush_reclamation()` could release-store the exact consumed position after the borrow ends. The writer already accepts this value. Keep the next automatic release aligned, including when the flush falls exactly on a boundary. Check mixed scalar and batch reads, repeated flushes and rollover. The caller would pay for the shared store when returning unused capacity matters.

3. **Cache a physical read window.** On a scalar refresh, convert the acquired range through the next reclamation boundary to a current pointer and an end pointer. The range is contiguous because segments divide the ring. Advance the pointer on each read and recover the logical position from the saved end when the window is exhausted. Account for a switch to a batch read or an explicit release halfway through a window. Compare both extremes: one item per acquisition and many items per acquisition. The trade is less per-item address arithmetic against more setup and private state.

4. **Limit publication to two banks for a large batch.** For a commit from `begin` to `end`, store `end` with release ordering into `bank(end)` first, then into `bank(begin)`. Use one store when they coincide. The reader waiting at `begin` can discover the whole batch. Publishing to the destination bank first is intended to give the reader a sufficiently recent value there when it eventually refreshes at `end`. This is a protocol hypothesis. Check the interleaving between the two stores, modulo-bank aliasing, and arbitrarily many wraps of a narrow counter with mixed single and batch writes. A large batch could drop from eight shared stores to at most two, but a singleton ending on a block boundary would gain a second store when the banks differ. That cost belongs in the decision.

## Copy API contract

`try_read(T&)` copies `sizeof(T)` bytes into its destination. A base subobject or a `[[no_unique_address]]` member can share storage with another member. Document the precondition for byte copies, or consider typed assignment for suitable payloads while preserving support for nonassignable, trivially copyable types. See the [C++23 object representation rules](https://timsong-cpp.github.io/cppwp/n4950/basic.types.general#3).
