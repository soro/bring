> Historical proposal. The optimistic registration protocol below is not a safe
> storage reservation. See [the reviewed SPMC candidate](spmc_queue.md) for the
> identified races, replacement admission protocol, and its safety argument.

Here is the original technical specification and implementation guide for the **Segmented SPMC Broadcast Queue**, retained as experiment history.

---

# Technical Specification: Segmented SPMC Broadcast Queue

## 1. Architectural Concept

This data structure is a **Single-Producer, Multi-Consumer (SPMC)** bounded ring buffer designed for high-frequency broadcasting (e.g., market data feeds). Unlike standard ring buffers that track read/write cursors per slot, this queue utilizes **Segmentation** to decouple the producer from the consumers.

* **Broadcast Semantics:** All consumers receive all messages (provided they keep up).
* **Blocking Producer:** The producer cannot overwrite data currently being read by any consumer (Zero Data Loss).
* **Wait-Free Consumer:** Consumers operate wait-free in the hot path using polling.
* **Segmentation Strategy:** The ring buffer is divided into  logical segments. Synchronization (checking for free space or registered readers) occurs *only* at segment boundaries, amortizing the cost of atomic operations.

---

## 2. Memory Structure & Layout

To prevent **False Sharing**, the structure relies on explicit alignment to `std::hardware_destructive_interference_size` (typically 64 bytes).

### 2.1. Global Shared State

1. **`SegmentMetadata` Array:**
* An array of size `NumSegments` (Power of 2).
* **Element:** `struct alignas(64) { std::atomic<uint64_t> reader_count; };`
* **Purpose:** Tracks how many consumers are currently active within a specific segment. Acts as a shared lock.


2. **`Entry` Buffer:**
* A contiguous array of size `QueueSize` (Power of 2).
* **Element:**
```cpp
struct Entry {
    std::atomic<uint8_t> generation; // Monotonic counter (1 bit wrapped)
    T value;                         // Payload
};

```


* **Invariant:** All `generation` flags must be initialized to `1` (opposite of the writer's starting generation `0`) to prevent consumers from reading uninitialized memory.


3. **`JoinMetadata` (The Anchor):**
* A single `std::atomic<uint16_t>`.
* **Packing:** `[ Generation (1 bit) | Segment Index (15 bits) ]`.
* **Purpose:** The single source of truth for new subscribers to locate the writer atomically.



### 2.2. Local State

* **Writer:** `writer_position` (index), `writer_current_segment`, `writer_generation` (0 or 1), `writer_next_segment_boundary`.
* **Reader:** `read_position`, `read_generation` (0 or 1), `registered_segment`.

---

## 3. Synchronization Protocols

The queue relies on three distinct synchronization protocols working in tandem.

### Protocol A: Data Integrity (The Generation Bit)

* **Writer Rule:** After writing payload -> `release` store generation.
* **Reader Rule:** `acquire` load generation -> If match, read payload.
* **Logic:** The writer toggles its local generation bit (0 -> 1 -> 0) every time it wraps around the buffer. A reader only consumes data if `entry.generation == reader.expected_generation`.

### Protocol B: Memory Safety (Segment Reference Counting)

* **Writer Transition:** Before entering Segment , the writer performs an `acquire` load on `SegmentMetadata[X].reader_count`. It proceeds only if the count is `0`.
* **Reader Transition:** When moving from Segment A to Segment B, use **Hand-Over-Hand Locking**:
1. **Enter B:** `fetch_add(1)` on Segment B (`relaxed`).
2. **Leave A:** `fetch_sub(1)` on Segment A (`acq_rel`).


* **Critical Ordering:** The decrement on the old segment must use `acq_rel` (or `release`) to act as a barrier. This ensures the increment on the new segment is visible to the writer before the old segment is released.



### Protocol C: Subscription Safety (Optimistic Concurrency Control)

* **Problem:** A race condition exists where a new subscriber reads the writer's position, but before it can register (increment count), the writer fills that segment and wraps around.
* **Solution:** An Optimistic Loop in `subscribe()`:
1. **Snapshot A:** atomic load `JoinMetadata` (`acquire`).
2. **Tentative Register:** `fetch_add(1)` on the segment indicated by Snapshot A (`relaxed`).
3. **Snapshot B:** atomic load `JoinMetadata` (`acquire`).
4. **Validation:**
* If `Snapshot A == Snapshot B`: Success.
* If `Snapshot A != Snapshot B`: Failure. `fetch_sub(1)` to undo registration (`release`) and **Retry Loop**.



---

## 4. Implementation Details (Optimizations)

To minimize CPU pipeline stalls, the implementation must utilize branchless logic and compiler hints (`[[unlikely]]` / `noinline`).

### 4.1. Branchless Wrap-Around (Writer)

Do not use `if (pos == size) pos = 0`. Instead, use arithmetic masking.

```cpp
// 1. Determine if wrapped (1 or 0)
bool wrapped = (next_segment == 0);

// 2. Apply mask to reset position (pos becomes 0 if wrapped, unchanged otherwise)
// Mask is 0xFFFFFFFF if wrapped, 0x00000000 otherwise
writer_position &= ~(-static_cast<uint32_t>(wrapped));

// 3. Flip generation (XOR with 1 if wrapped)
writer_generation ^= static_cast<uint8_t>(wrapped);

```

### 4.2. Branchless Polling (Reader Hot Path)

The hot path in `poll()` must avoid the unpredictable branch `if (ready)`.

```cpp
Entry<T>* entry = &queue->values[read_position];
uint8_t entry_gen = entry->generation.load(std::memory_order_acquire);

// 1. Check readiness
bool ready = (entry_gen == read_generation);

// 2. Create pointer mask (all 1s if ready, all 0s if not)
uintptr_t mask = -static_cast<uintptr_t>(ready);

// 3. Increment position conditionally (add 1 only if ready)
read_position += (1 & mask);

// 4. Return masked pointer (returns valid address if ready, nullptr if not)
return reinterpret_cast<T*>(reinterpret_cast<uintptr_t>(&entry->value) & mask);

```

---

## 5. Testing & Benchmarking Strategy

### 5.1. Verification Requirements (Unit Tests)

Use GoogleTest with **ThreadSanitizer (TSan)** enabled (`-fsanitize=thread`).

1. **The "Lap" Race:** Spawn 1 writer (infinite loop) and N readers (subscribe -> read 10 -> unsubscribe -> repeat). Verify `reader_counts` never corrupts (underflows) or deadlocks.
2. **Blocking Behavior:** Create a scenario where a reader subscribes but stops polling. The writer must eventually fail to `allocate()` and must **not** overwrite the reader's segment.
3. **Wrap-Around Correctness:** Write `2 * QueueSize + 1` items. Verify the reader receives strict monotonic sequence `0` to `2*Size`.

### 5.2. Benchmarking Comparisons

Compare against two specific GitHub-discoverable implementations using Google Benchmark.

**1. Competitor A: LMAX Disruptor (C++ Port)**

* **Repo:** Look for `Abc-Arbitrage/Fdisruptor` or `disruptor-cpp`.
* **Setup:** 1 Producer, N Consumers, `YieldingWaitStrategy`.
* **Analysis:** Disruptor uses "Min-Gating" (Writer checks `min(all_reader_sequences)`). This causes cache-line bouncing as N increases.
* **Hypothesis:** `BroadcastQueue` outperforms at high N (>8) because the writer checks only one cache line (`reader_count`) regardless of N.
