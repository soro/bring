#ifndef BROADCAST_QUEUE_HPP
#define BROADCAST_QUEUE_HPP

#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <optional>
#include <type_traits>
#include <utility>

// =================================================================================================
//                               CONFIGURATION & HELPER MACROS
// =================================================================================================

#ifndef BRING_CACHE_LINE_SIZE
#define BRING_CACHE_LINE_SIZE 64
#endif

#ifndef BRING_FORCE_INLINE
#if defined(__GNUC__) || defined(__clang__)
#define BRING_FORCE_INLINE __attribute__((always_inline)) inline
#elif defined(_MSC_VER)
#define BRING_FORCE_INLINE __forceinline
#else
#define BRING_FORCE_INLINE inline
#endif
#endif

#ifndef BRING_NO_INLINE
#if defined(__GNUC__) || defined(__clang__)
#define BRING_NO_INLINE __attribute__((noinline))
#elif defined(_MSC_VER)
#define BRING_NO_INLINE __declspec(noinline)
#else
#define BRING_NO_INLINE
#endif
#endif

#ifndef BRING_COLD_PATH
#if defined(__GNUC__) || defined(__clang__)
#define BRING_COLD_PATH __attribute__((cold))
#else
#define BRING_COLD_PATH
#endif
#endif

template <typename T>
concept StandardLayout = std::is_standard_layout_v<T>;

// =================================================================================================
//                               INTERNAL DATA STRUCTURES
// =================================================================================================

// A single slot in the ring buffer.
// We align EACH entry to the cache line size.
// Trade-off: Uses more memory (padding), but guarantees that a Writer at index `i`
// never invalidates the cache line of a Reader at index `i-1`.
// In low-latency broadcast, this stability is often worth the capacity cost.
template <StandardLayout T> struct alignas(BRING_CACHE_LINE_SIZE) Entry
{
    std::atomic<uint8_t> generation; // Monotonic flag (toggles 0 <-> 1)
    T value;                         // Payload
};

// Tracks active readers in a specific segment.
// Aligned to prevent false sharing between counters of adjacent segments.
struct alignas(BRING_CACHE_LINE_SIZE) SegmentMetadata
{
    std::atomic<uint64_t> reader_count;
};

// =================================================================================================
//                               BROADCAST QUEUE IMPLEMENTATION
// =================================================================================================

template <StandardLayout T, uint32_t QueueSize, uint32_t NumSegments> struct BroadcastQueue
{
    // ---------------------------------------------------------------------------------------------
    // Static Assertions & Constants
    // ---------------------------------------------------------------------------------------------
    static_assert(std::has_single_bit(QueueSize), "QueueSize must be a power of two");
    static_assert(std::has_single_bit(NumSegments), "NumSegments must be a power of two");
    static_assert(QueueSize >= NumSegments, "QueueSize must be >= NumSegments");

    static constexpr uint32_t SEGMENT_SIZE = QueueSize / NumSegments;
    static constexpr uint32_t SEGMENT_MASK = NumSegments - 1;

    // Precomputed boundaries allow the compiler to optimize checks without runtime arithmetic
    static constexpr std::array<uint32_t, NumSegments> SEGMENT_BOUNDARIES = []()
    {
        std::array<uint32_t, NumSegments> boundaries{};
        for (uint32_t i = 0; i < NumSegments; ++i)
        {
            boundaries[i] = (i + 1) * SEGMENT_SIZE;
        }
        boundaries[NumSegments - 1] = QueueSize; // Explicit clamp
        return boundaries;
    }();

  private:
    // ---------------------------------------------------------------------------------------------
    // Data Layout
    // ---------------------------------------------------------------------------------------------

    // 1. Shared Reader Counts (Read/Write by Readers, Read by Writer)
    alignas(BRING_CACHE_LINE_SIZE) std::array<SegmentMetadata, NumSegments> segment_metadata_;

    // 2. Data Buffer (Read by Readers, Written by Writer)
    // The array alignment combined with Entry alignment ensures strictly aligned access.
    alignas(BRING_CACHE_LINE_SIZE) std::array<Entry<T>, QueueSize> values_;

    // 3. Writer Local State (Isolated on its own cache line)
    // Padding ensures the writer's hot variables don't share a line with 'join_metadata_'
    struct alignas(BRING_CACHE_LINE_SIZE) WriterState
    {
        uint32_t position;
        uint32_t next_boundary;
        uint8_t generation; // 0 or 1
        uint16_t current_segment;
    } writer_;

    // 4. Join Metadata (Written by Writer, Read by Subscribers)
    // Layout: [ Generation (16 bit) | Segment (16 bits) ]
    // Using 32-bit atomic allows support for up to 65536 segments.
    alignas(BRING_CACHE_LINE_SIZE) std::atomic<uint32_t> join_metadata_;

    // --- Helpers for Metadata Packing ---
    static constexpr uint32_t pack_metadata(uint8_t gen, uint16_t seg) noexcept
    {
        return (static_cast<uint32_t>(gen) << 16) | seg;
    }
    static constexpr uint8_t unpack_gen(uint32_t val) noexcept
    {
        return static_cast<uint8_t>((val >> 16) & 0xFF);
    }
    static constexpr uint16_t unpack_seg(uint32_t val) noexcept
    {
        return static_cast<uint16_t>(val & 0xFFFF);
    }

  public:
    BroadcastQueue() noexcept
    {
        // Init Reader Counts
        for (auto &seg : segment_metadata_)
        {
            seg.reader_count.store(0, std::memory_order_relaxed);
        }

        // Init Entries: Set generation to 1 (Writer starts at 0).
        // This ensures readers don't read uninitialized garbage on the first lap.
        for (auto &entry : values_)
        {
            entry.generation.store(1, std::memory_order_relaxed);
        }

        // Init Writer State
        writer_.position = 0;
        writer_.generation = 0;
        writer_.current_segment = 0;
        writer_.next_boundary = SEGMENT_BOUNDARIES[0];

        // Publish Initial State
        join_metadata_.store(pack_metadata(0, 0), std::memory_order_release);
    }

    BroadcastQueue(const BroadcastQueue &) = delete;
    BroadcastQueue &operator=(const BroadcastQueue &) = delete;

    // =============================================================================================
    // Write Guard (RAII for Zero-Copy Writes)
    // =============================================================================================
    class WriteGuard
    {
        Entry<T> *entry_;
        uint8_t target_gen_;

      public:
        BRING_FORCE_INLINE WriteGuard(Entry<T> *e, uint8_t g) : entry_(e), target_gen_(g) {}

        // Commit on destruction: Publish the new generation
        BRING_FORCE_INLINE ~WriteGuard()
        {
            if (entry_)
            {
                // Release ensures payload writes are visible before generation update
                entry_->generation.store(target_gen_, std::memory_order_release);
            }
        }

        // Move Semantics
        WriteGuard(WriteGuard &&other) noexcept : entry_(other.entry_), target_gen_(other.target_gen_)
        {
            other.entry_ = nullptr;
        }
        WriteGuard &operator=(WriteGuard &&) = delete; // Move-assignment not strictly needed for Guard

        // Zero-Copy API
        template <typename... Args> void emplace(Args &&...args)
        {
            std::construct_at(&entry_->value, std::forward<Args>(args)...);
        }

        BRING_FORCE_INLINE T *data() noexcept
        {
            return &entry_->value;
        }
    };

    // =============================================================================================
    // Subscriber (Reader Handle)
    // =============================================================================================
    class Subscriber
    {
        friend struct BroadcastQueue;

        BroadcastQueue *queue_ = nullptr;
        uint32_t r_pos_ = 0;
        uint32_t r_next_boundary_ = 0;
        uint8_t r_gen_ = 0;
        uint16_t r_seg_ = 0;

        Subscriber(BroadcastQueue *q, uint32_t pos, uint8_t gen, uint16_t seg) : queue_(q), r_pos_(pos), r_gen_(gen), r_seg_(seg)
        {
            r_next_boundary_ = SEGMENT_BOUNDARIES[seg];
        }

        // --- Cold Path: Segment Transition ---
        // Outlined to keep the hot poll() path small in I-Cache
        BRING_NO_INLINE BRING_COLD_PATH void handle_transition() noexcept
        {
            // 1. Branchless Wrap-Around
            // Logic: if (pos == Size) pos = 0;
            const bool wrapped = (r_pos_ == QueueSize);
            r_gen_ ^= static_cast<uint8_t>(wrapped);

            // Mask: -1 (0xFF..) if wrapped, 0 otherwise.
            const uint32_t wrap_mask = -static_cast<int32_t>(wrapped);
            r_pos_ &= ~wrap_mask;

            // 2. Determine Next Segment
            const uint16_t prev_seg = r_seg_;
            const uint16_t next_seg = (prev_seg + 1) & SEGMENT_MASK;

            // 3. Hand-Over-Hand Locking
            // Enter next segment (Relaxed is safe; barrier in Leave ensures ordering)
            queue_->segment_metadata_[next_seg].reader_count.fetch_add(1, std::memory_order_relaxed);

            // Leave old segment (AcqRel is Critical: Enter Next must happen before Leave Prev)
            queue_->segment_metadata_[prev_seg].reader_count.fetch_sub(1, std::memory_order_acq_rel);

            // 4. Update Local State
            r_seg_ = next_seg;
            r_next_boundary_ = SEGMENT_BOUNDARIES[next_seg];
        }

      public:
        Subscriber() = default;

        // Cleanup: Deregister from current segment
        ~Subscriber()
        {
            if (queue_)
            {
                queue_->segment_metadata_[r_seg_].reader_count.fetch_sub(1, std::memory_order_release);
            }
        }

        // Move Semantics
        Subscriber(Subscriber &&other) noexcept : queue_(other.queue_), r_pos_(other.r_pos_), r_next_boundary_(other.r_next_boundary_), r_gen_(other.r_gen_), r_seg_(other.r_seg_)
        {
            other.queue_ = nullptr;
        }

        Subscriber &operator=(Subscriber &&other) noexcept
        {
            if (this != &other)
            {
                if (queue_)
                {
                    queue_->segment_metadata_[r_seg_].reader_count.fetch_sub(1, std::memory_order_release);
                }
                queue_ = other.queue_;
                r_pos_ = other.r_pos_;
                r_next_boundary_ = other.r_next_boundary_;
                r_gen_ = other.r_gen_;
                r_seg_ = other.r_seg_;
                other.queue_ = nullptr;
            }
            return *this;
        }

        // -----------------------------------------------------------------------------------------
        // Hybrid Poll: Branch for Structure, Branchless for Data
        // -----------------------------------------------------------------------------------------
        BRING_FORCE_INLINE T *poll() noexcept
        {
            if (!queue_)
                return nullptr;

            // Optimization 1: Structural Check (USE A BRANCH)
            // The segment stride is perfectly predictable (N-1 Not Taken, 1 Taken).
            // A branch allows the CPU to speculatively prefetch the next data slot
            // while the instruction pointer is resolved.
            if (r_pos_ == r_next_boundary_) [[unlikely]]
            {
                // Deadlock Fix: Lazy Transition.
                // We must NOT increment the reader count for the next segment until we know
                // the writer has actually written data there. Otherwise, we might race:
                // Reader enters Next Seg -> Writer tries to enter Next Seg -> Writer sees Reader -> Blocks.

                const bool wrapping = (r_pos_ == QueueSize);
                const uint32_t peek_idx = wrapping ? 0 : r_pos_;
                const uint8_t expected_gen = r_gen_ ^ static_cast<uint8_t>(wrapping);

                if (queue_->values_[peek_idx].generation.load(std::memory_order_acquire) != expected_gen)
                {
                    return nullptr; // Data not ready, Writer hasn't committed here yet.
                }

                // Data is ready. Safe to lock the next segment.
                handle_transition();
            }

            Entry<T> *entry = &queue_->values_[r_pos_];
            const uint8_t entry_gen = entry->generation.load(std::memory_order_acquire);

            // Optimization 2: Data Readiness (USE BRANCHLESS)
            // Data arrival is temporally unpredictable. A branch here would mispredict
            // on "wake up" (when data arrives), causing a ~20 cycle pipeline flush.

            const bool ready = (entry_gen == r_gen_);

            // Create mask: 0xFF..FF if ready, 0x00..00 if not
            const uintptr_t mask = -static_cast<uintptr_t>(ready);

            // Conditional Increment: pos += 1 if ready, += 0 if not
            r_pos_ += static_cast<uint32_t>(ready);

            // Conditional Return: Returns pointer if ready, nullptr if not
            return reinterpret_cast<T *>(reinterpret_cast<uintptr_t>(&entry->value) & mask);
        }
    };

    // =============================================================================================
    // Public API
    // =============================================================================================

    // --- Subscription (Optimistic Concurrency Control) ---
    Subscriber subscribe() noexcept
    {
        uint32_t snap_a, snap_b;
        uint16_t seg;

        // OCC Retry Loop: Handles the race where writer moves while we register
        while (true)
        {
            // 1. Snapshot A (Acquire)
            snap_a = join_metadata_.load(std::memory_order_acquire);
            seg = unpack_seg(snap_a);

            // 2. Tentatively Register
            // SeqCst (StoreLoad Barrier) ensures this Increment is visible before the next Load
            segment_metadata_[seg].reader_count.fetch_add(1, std::memory_order_seq_cst);

            // 3. Snapshot B (Acquire)
            snap_b = join_metadata_.load(std::memory_order_acquire);

            // 4. Validate
            if (snap_a == snap_b)
            {
                break; // Success: Writer did not move
            }

            // Failure: Undo and Retry
            segment_metadata_[seg].reader_count.fetch_sub(1, std::memory_order_release);
        }

        uint8_t gen = unpack_gen(snap_a);
        // Start position is the beginning of the segment the writer is currently in
        uint32_t start_pos = static_cast<uint32_t>(seg) * SEGMENT_SIZE;
        return Subscriber(this, start_pos, gen, seg);
    }

    // --- Allocation (Writer) ---
    BRING_FORCE_INLINE std::optional<WriteGuard> allocate() noexcept
    {
        // Structural Boundary Check (Branch optimized for prefetching)
        if (writer_.position == writer_.next_boundary) [[unlikely]]
        {
            if (!handle_writer_transition())
            {
                return std::nullopt; // Queue Full / Readers Slow
            }
        }

        // Hot Path
        Entry<T> *entry = &values_[writer_.position];
        writer_.position++;
        return WriteGuard(entry, writer_.generation);
    }

  private:
    // --- Cold Path: Writer Transition ---
    BRING_NO_INLINE BRING_COLD_PATH bool handle_writer_transition() noexcept
    {
        const uint16_t next_seg = (writer_.current_segment + 1) & SEGMENT_MASK;

        // Check availability (Acquire syncs with Reader Release/AcqRel)
        if (segment_metadata_[next_seg].reader_count.load(std::memory_order_acquire) != 0)
        {
            return false;
        }

        writer_.current_segment = next_seg;
        writer_.next_boundary = SEGMENT_BOUNDARIES[next_seg];

        // Branchless Wrap-Around
        const bool wrapped = (next_seg == 0);
        writer_.generation ^= static_cast<uint8_t>(wrapped);

        const uint32_t wrap_mask = -static_cast<int32_t>(wrapped);
        writer_.position &= ~wrap_mask;

        // Publish Join Metadata (Release)
        const uint32_t new_meta = pack_metadata(writer_.generation, writer_.current_segment);
        join_metadata_.store(new_meta, std::memory_order_release);
        return true;
    }
};

#endif // BROADCAST_QUEUE_HPP
