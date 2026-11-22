#pragma once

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
#include <span>
#include <type_traits>

// =================================================================================================
//                               PLATFORM CONFIGURATION
// =================================================================================================

#ifndef BRING_CACHE_LINE_SIZE
#define BRING_CACHE_LINE_SIZE 64
#endif

#ifndef BRING_FORCE_INLINE
#if defined(__GNUC__) || defined(__clang__)
#define BRING_FORCE_INLINE __attribute__((always_inline)) inline
#else
#define BRING_FORCE_INLINE inline
#endif
#endif

#ifndef BRING_UNLIKELY
#if defined(__GNUC__) || defined(__clang__)
#define BRING_UNLIKELY(x) __builtin_expect(!!(x), 0)
#else
#define BRING_UNLIKELY(x) (x)
#endif
#endif

#ifndef BRING_LIKELY
#if defined(__GNUC__) || defined(__clang__)
#define BRING_LIKELY(x) __builtin_expect(!!(x), 1)
#else
#define BRING_LIKELY(x) (x)
#endif
#endif

// =================================================================================================
//                               BROADCAST RING BUFFER
// =================================================================================================

template <uint64_t BufferSize, uint32_t NumSegments> class BroadcastRingBuffer
{
    static_assert(std::has_single_bit(BufferSize), "BufferSize must be a power of two");
    static_assert(std::has_single_bit(NumSegments), "NumSegments must be a power of two");
    static_assert(BufferSize % NumSegments == 0, "Buffer must divide evenly by segments");

    static constexpr uint64_t SEGMENT_SIZE = BufferSize / NumSegments;
    static constexpr uint32_t SEGMENT_MASK = NumSegments - 1;
    static constexpr uint64_t SEGMENT_SHIFT = std::countr_zero(SEGMENT_SIZE);

    // 8-byte alignment required for atomic uint64_t access on most platforms
    static constexpr uint64_t ALIGNMENT = 8;

    static_assert(BufferSize <= 0xFFFFFFFF, "BufferSize must fit in 32 bits for header packing");

    // --- Header Sentinels ---
    // The header is simply a uint64_t offset to the NEXT header.
    static constexpr uint64_t HDR_WAIT = 0; // "End of Stream"
    static constexpr uint64_t HDR_PAD = 1;  // "Skip to Next Segment"

    static constexpr uint64_t align_up(uint64_t s)
    {
        return (s + (ALIGNMENT - 1)) & ~(ALIGNMENT - 1);
    }

    static constexpr uint32_t get_segment_idx(uint64_t pos)
    {
        return static_cast<uint32_t>((pos >> SEGMENT_SHIFT) & SEGMENT_MASK);
    }

  private:
    // 1. Reader Counts (One per segment)
    // Aligned to prevent false sharing between counters.
    struct alignas(BRING_CACHE_LINE_SIZE) Segment
    {
        std::atomic<uint64_t> reader_count{0};
    };
    std::array<Segment, NumSegments> segments_;

    // 2. Buffer Memory
    // Managed manually to ensure cache-line alignment of the base pointer.
    alignas(BRING_CACHE_LINE_SIZE) std::unique_ptr<std::byte[]> buffer_;

    // 3. Writer State (Isolated)
    struct alignas(BRING_CACHE_LINE_SIZE) WriterState
    {
        uint64_t pos;         // Current Write Head (Offset)
        uint64_t limit;       // End of the current owned segment
        uint32_t current_seg; // Current Segment Index
        uint32_t generation;  // Monotonic counter for Join safety
    } writer_;

    // 4. Join Metadata
    // Packed: [ Generation (32) | Segment Index (32) ]
    // New readers join at the START of the indicated segment.
    alignas(BRING_CACHE_LINE_SIZE) std::atomic<uint64_t> join_meta_;

  public:
    BroadcastRingBuffer() : buffer_(new (std::align_val_t{BRING_CACHE_LINE_SIZE}) std::byte[BufferSize])
    {
        // Zero buffer to ensure all headers are initially HDR_WAIT (0)
        std::memset(buffer_.get(), 0, BufferSize);

        // Writer starts owning Segment 0
        writer_.pos = 0;
        writer_.limit = SEGMENT_SIZE;
        writer_.current_seg = 0;
        writer_.generation = 0;

        // Init Join Meta: Gen 0, Seg 0
        join_meta_.store(0, std::memory_order_release);
    }

    // =============================================================================================
    // Write Guard (Zero-Copy RAII)
    // =============================================================================================
    class WriteGuard
    {
        BroadcastRingBuffer *ring_;
        uint64_t header_pos_;
        uint64_t next_header_val_; // Packed (Size << 32) | NextOffset

      public:
        WriteGuard(BroadcastRingBuffer *r, uint64_t h, uint64_t n) : ring_(r), header_pos_(h), next_header_val_(n) {}

        ~WriteGuard()
        {
            if (ring_)
                commit();
        }

        // Move-only
        WriteGuard(WriteGuard &&o) noexcept : ring_(o.ring_), header_pos_(o.header_pos_), next_header_val_(o.next_header_val_)
        {
            o.ring_ = nullptr;
        }

        std::byte *data()
        {
            return ring_->buffer_.get() + header_pos_ + sizeof(uint64_t);
        }

        BRING_FORCE_INLINE void commit()
        {
            // Link the current header to the next position.
            // Release guarantees payload is visible before the link is established.
            auto *ptr = reinterpret_cast<uint64_t *>(ring_->buffer_.get() + header_pos_);
            std::atomic_ref<uint64_t>(*ptr).store(next_header_val_, std::memory_order_release);
            ring_ = nullptr;
        }
    };

    // =============================================================================================
    // Allocator (Writer)
    // =============================================================================================
    std::optional<WriteGuard> allocate(size_t size)
    {
        const uint64_t needed = sizeof(uint64_t) + align_up(size);

        // --- Strategy: No Straddling ---
        // If a message doesn't fit in the current segment, we Pad and Skip.
        // We use '>=' to strict check: if we land exactly on the boundary,
        // we must transition to claim/zero the next segment safely.

        if (BRING_UNLIKELY(writer_.pos + needed >= writer_.limit))
        {
            // 1. Identify Next Segment
            uint32_t next_seg_idx = (writer_.current_seg + 1) & SEGMENT_MASK;
            uint64_t next_seg_start = static_cast<uint64_t>(next_seg_idx) * SEGMENT_SIZE;

            // 2. Check Availability
            // We only need to check the NEW segment we are entering.
            auto cnt = segments_[next_seg_idx].reader_count.load(std::memory_order_acquire);
            if (cnt != 0)
                return std::nullopt; // Blocked by readers

            // 3. Commit Padding Header (if space exists)
            // Tells readers: "Jump to start of next segment"
            if (writer_.pos < writer_.limit)
            {
                auto *curr_ptr = reinterpret_cast<uint64_t *>(buffer_.get() + writer_.pos);
                std::atomic_ref<uint64_t>(*curr_ptr).store(HDR_PAD, std::memory_order_release);
            }

            // 4. Advance Writer State
            writer_.current_seg = next_seg_idx;
            writer_.pos = next_seg_start;
            writer_.limit = next_seg_start + SEGMENT_SIZE;

            // Handle Wrap to 0 (Physical Ring Logic)
            if (writer_.pos == BufferSize)
            {
                writer_.pos = 0;
                writer_.limit = SEGMENT_SIZE;
                writer_.generation++; // Increment generation on full lap
            }

            // 5. Look-Ahead Zeroing (Critical)
            // We just claimed a new segment. We MUST zero its first header
            // so readers don't see garbage from the previous lap.
            auto *new_head_ptr = reinterpret_cast<uint64_t *>(buffer_.get() + writer_.pos);
            std::atomic_ref<uint64_t>(*new_head_ptr).store(HDR_WAIT, std::memory_order_relaxed);

            // 6. Update Join Metadata
            // New subscribers will join at the start of this fresh segment.
            uint64_t new_meta = (static_cast<uint64_t>(writer_.generation) << 32) | writer_.current_seg;
            join_meta_.store(new_meta, std::memory_order_release);

            // Recurse to allocate in the new space
            return allocate(size);
        }

        // --- Normal Allocation ---
        uint64_t next_pos = writer_.pos + needed;

        // Look-Ahead Zeroing (The Barrier)
        // Ensure the *next* header is 0 before we point to it.
        auto *next_ptr = reinterpret_cast<uint64_t *>(buffer_.get() + next_pos);
        std::atomic_ref<uint64_t>(*next_ptr).store(HDR_WAIT, std::memory_order_relaxed);

        uint64_t curr = writer_.pos;
        writer_.pos = next_pos;

        // Pack Size (High 32) and Next Pos (Low 32)
        uint64_t packed_header = (static_cast<uint64_t>(size) << 32) | static_cast<uint32_t>(next_pos);
        return WriteGuard(this, curr, packed_header);
    }

    // =============================================================================================
    // Subscriber (Reader)
    // =============================================================================================
    class Subscriber
    {
        friend class BroadcastRingBuffer;

        BroadcastRingBuffer *ring_ = nullptr;
        uint64_t pos_ = 0;        // Current Header Offset
        uint32_t active_seg_ = 0; // The segment we hold a lock on
        bool has_lock_ = false;

        Subscriber(BroadcastRingBuffer *r, uint64_t p, uint32_t s) : ring_(r), pos_(p), active_seg_(s), has_lock_(true) {}

        void transition_lock(uint32_t new_seg)
        {
            if (new_seg != active_seg_)
            {
                // Hand-Over-Hand Locking: Enter New -> Leave Old
                ring_->segments_[new_seg].reader_count.fetch_add(1, std::memory_order_relaxed);
                ring_->segments_[active_seg_].reader_count.fetch_sub(1, std::memory_order_acq_rel);
                active_seg_ = new_seg;
            }
        }

      public:
        Subscriber() = default;

        ~Subscriber()
        {
            if (ring_ && has_lock_)
            {
                ring_->segments_[active_seg_].reader_count.fetch_sub(1, std::memory_order_release);
            }
        }

        Subscriber(Subscriber &&o) noexcept : ring_(o.ring_), pos_(o.pos_), active_seg_(o.active_seg_), has_lock_(o.has_lock_)
        {
            o.ring_ = nullptr;
            o.has_lock_ = false;
        }

        Subscriber &operator=(Subscriber &&o) noexcept
        {
            if (this != &o)
            {
                if (ring_ && has_lock_)
                    ring_->segments_[active_seg_].reader_count.fetch_sub(1, std::memory_order_release);
                ring_ = o.ring_;
                pos_ = o.pos_;
                active_seg_ = o.active_seg_;
                has_lock_ = o.has_lock_;
                o.ring_ = nullptr;
                o.has_lock_ = false;
            }
            return *this;
        }

        std::optional<std::span<const std::byte>> poll()
        {
            if (!ring_)
                return std::nullopt;

            while (true)
            {
                // 1. Read Header (Acquire to see payload if valid)
                auto *ptr = reinterpret_cast<uint64_t *>(ring_->buffer_.get() + pos_);
                uint64_t header_val = std::atomic_ref<uint64_t>(*ptr).load(std::memory_order_acquire);

                // 2. Check Wait (Sentinel 0)
                if (header_val == HDR_WAIT)
                    return std::nullopt;

                // 3. Check Pad/Wrap (Sentinel 1)
                if (header_val == HDR_PAD)
                {
                    // Jump to start of next segment.
                    uint32_t next_seg_idx = (active_seg_ + 1) & SEGMENT_MASK;

                    // Critical: Move Lock BEFORE reading data in new segment
                    transition_lock(next_seg_idx);

                    // Update Pos to start of new segment (handle wrap to 0)
                    pos_ = static_cast<uint64_t>(next_seg_idx) * SEGMENT_SIZE;
                    if (pos_ == BufferSize)
                        pos_ = 0;

                    continue; // Loop again to read real header
                }

                // 4. Valid Data
                uint32_t size = static_cast<uint32_t>(header_val >> 32);
                uint32_t next_offset = static_cast<uint32_t>(header_val & 0xFFFFFFFF);

                // Payload is between [pos + 8, next_offset)
                std::byte *data = ring_->buffer_.get() + pos_ + sizeof(uint64_t);

                // Advance internal position for the *next* call.
                // Note: We do NOT release the lock yet. We hold the lock on 'active_seg_'
                // which contains the data we are returning.
                pos_ = next_offset;

                return std::span<const std::byte>{data, size};
            }
        }
    };

    // =============================================================================================
    // Subscribe (OCC Loop)
    // =============================================================================================
    Subscriber subscribe()
    {
        uint64_t snap_a, snap_b;
        uint32_t seg_idx;

        while (true)
        {
            // 1. Snapshot A
            snap_a = join_meta_.load(std::memory_order_acquire);
            seg_idx = static_cast<uint32_t>(snap_a); // Lower 32 bits

            // 2. Tentative Lock
            segments_[seg_idx].reader_count.fetch_add(1, std::memory_order_seq_cst);

            // 3. Snapshot B
            snap_b = join_meta_.load(std::memory_order_acquire);

            if (snap_a == snap_b)
                break; // Success

            // Failure: Writer moved. Back off and retry.
            segments_[seg_idx].reader_count.fetch_sub(1, std::memory_order_release);
        }

        // Calculate Start Position (Start of that segment)
        uint64_t start_pos = static_cast<uint64_t>(seg_idx) * SEGMENT_SIZE;
        return Subscriber(this, start_pos, seg_idx);
    }
};
