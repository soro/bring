#include <atomic>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <optional>
#include <type_traits>
#include <utility>

// =================================================================================================
//                               PLATFORM CONFIGURATION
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

#ifndef BRING_CPU_PAUSE
#if (defined(__GNUC__) || defined(__clang__)) && (defined(__x86_64__) || defined(__i386__))
#include <immintrin.h>
#define BRING_CPU_PAUSE() _mm_pause()
#elif (defined(__GNUC__) || defined(__clang__)) && defined(__aarch64__)
#define BRING_CPU_PAUSE() asm volatile("yield")
#elif defined(_MSC_VER)
#include <intrin.h>
#define BRING_CPU_PAUSE() _mm_pause()
#else
#define BRING_CPU_PAUSE()
#endif
#endif

// =================================================================================================
//                               INTERNAL STRUCTURES
// =================================================================================================

// 1. Safety Plane: Active Reader Counts for coarse-grained segments.
// Padded to ensure each counter resides on a unique cache line.
struct alignas(BRING_CACHE_LINE_SIZE) SafetyCounter
{
    std::atomic<size_t> reader_count;
};

// 2. Availability Plane: Hierarchical Cursors.
// Explicit padding ensures 'block_pos' (Read-Mostly) and 'intra_pos' (Write-Heavy)
// reside on distinct cache lines to prevent False Sharing.
struct alignas(BRING_CACHE_LINE_SIZE) AvailabilityCursors
{
    // Warm Cursor: Updated once per Block. Readers poll this first.
    std::atomic<size_t> block_pos;

    // Explicit padding
    char _pad[BRING_CACHE_LINE_SIZE - sizeof(std::atomic<size_t>)];

    // Hot Cursor: Updated every commit. Readers poll this only when caught up.
    std::atomic<size_t> intra_pos;
};

// =================================================================================================
//                               BROADCAST QUEUE IMPLEMENTATION
// =================================================================================================

/**
 * @tparam T Payload type.
 * @tparam Size Total buffer size (Power of 2).
 * @tparam BlockSize Granularity of the "Warm" cursor update (Power of 2).
 * @tparam NumSafetySegments Number of coarse segments for anti-lapping (Power of 2).
 */
template <typename T, size_t Size, size_t BlockSize = 64, size_t NumSafetySegments = 4> struct BroadcastQueue
{
    static_assert(std::has_single_bit(Size), "Size must be power of 2");
    static_assert(std::has_single_bit(BlockSize), "BlockSize must be power of 2");
    static_assert(std::has_single_bit(NumSafetySegments), "SafetySegments must be power of 2");
    static_assert(Size >= NumSafetySegments * BlockSize, "Size must be sufficient for segments and blocks");

  private:
    static constexpr size_t MASK = Size - 1;

    // Safety Plane Constants
    static constexpr size_t SAFETY_SEG_SIZE = Size / NumSafetySegments;
    static constexpr size_t SAFETY_MASK = NumSafetySegments - 1;
    static constexpr size_t SAFETY_SHIFT = std::countr_zero(SAFETY_SEG_SIZE);

    // Availability Plane Constants
    static constexpr size_t BLOCK_MASK = BlockSize - 1;

    // ---------------------------------------------------------------------------------------------
    // Memory Layout (Strict Isolation)
    // ---------------------------------------------------------------------------------------------

    // 1. Data Plane: Contiguous T array.
    std::unique_ptr<T[]> buffer_;

    // 2. Safety Plane: Array of reader counts.
    std::unique_ptr<SafetyCounter[]> safety_counts_;

    // 3. Availability Plane: Cursors (Block & Intra).
    std::unique_ptr<AvailabilityCursors> cursors_;

    // 4. Writer Local State (Isolated on its own cache line)
    struct alignas(BRING_CACHE_LINE_SIZE) WriterState
    {
        size_t pos;
        size_t safety_limit; // Position where current safety segment ends
        size_t safety_idx;   // Current safety segment index
    } writer_;

  public:
    BroadcastQueue() : buffer_(std::make_unique<T[]>(Size)), safety_counts_(std::make_unique<SafetyCounter[]>(NumSafetySegments)), cursors_(std::make_unique<AvailabilityCursors>())
    {
        for (size_t i = 0; i < NumSafetySegments; ++i)
        {
            safety_counts_[i].reader_count.store(0, std::memory_order_relaxed);
        }
        cursors_->block_pos.store(0, std::memory_order_relaxed);
        cursors_->intra_pos.store(0, std::memory_order_release);

        writer_ = {0, SAFETY_SEG_SIZE, 0};
    }

    BroadcastQueue(const BroadcastQueue &) = delete;
    BroadcastQueue &operator=(const BroadcastQueue &) = delete;

    // =============================================================================================
    // Write Guard (Zero-Copy & Hierarchical Commit)
    // =============================================================================================
    class WriteGuard
    {
        T *ptr_;
        std::atomic<size_t> *intra_ptr_;
        std::atomic<size_t> *block_ptr_; // nullptr unless at boundary
        size_t commit_pos_;

      public:
        // We hoist the "is block boundary?" check to the allocate() method to remove
        // branches from the critical destructor path.
        BRING_FORCE_INLINE WriteGuard(T *p, std::atomic<size_t> *ip, std::atomic<size_t> *bp, size_t pos) : ptr_(p), intra_ptr_(ip), block_ptr_(bp), commit_pos_(pos) {}

        BRING_FORCE_INLINE ~WriteGuard()
        {
            if (ptr_)
            {
                // 1. Commit Hot Cursor (Always)
                // Release ensures payload is visible to anyone polling 'intra_pos'.
                intra_ptr_->store(commit_pos_, std::memory_order_release);

                // 2. Commit Warm Cursor (Conditional)
                // Only non-null at block boundaries.
                // Release ensures readers checking ONLY 'block_pos' also see the payload.
                if (block_ptr_)
                {
                    block_ptr_->store(commit_pos_, std::memory_order_release);
                }
            }
        }

        WriteGuard(WriteGuard &&o) noexcept : ptr_(o.ptr_), intra_ptr_(o.intra_ptr_), block_ptr_(o.block_ptr_), commit_pos_(o.commit_pos_)
        {
            o.ptr_ = nullptr;
        }

        template <typename... Args> void emplace(Args &&...args)
        {
            std::construct_at(ptr_, std::forward<Args>(args)...);
        }
        BRING_FORCE_INLINE T *data() noexcept
        {
            return ptr_;
        }
    };

    // =============================================================================================
    // Subscriber (Reader)
    // =============================================================================================
    class Subscriber
    {
        friend struct BroadcastQueue;

        BroadcastQueue *q_ = nullptr;

        size_t r_pos_ = 0;          // Monotonic Read Position
        size_t r_cached_limit_ = 0; // Hierarchical Cache (Block or Intra)

        // Safety Tracking
        size_t r_safety_boundary_ = 0; // Monotonic index where the next safety segment begins
        size_t r_safety_idx_ = 0;      // Current Safety Segment Index

        Subscriber(BroadcastQueue *q, size_t pos, size_t safety_idx) : q_(q), r_pos_(pos), r_cached_limit_(0), r_safety_idx_(safety_idx)
        {
            // Calculate boundary: Start of the NEXT safety segment
            // We align r_pos to the segment size to find the base.
            size_t seg_base = (r_pos_ >> SAFETY_SHIFT) << SAFETY_SHIFT;
            r_safety_boundary_ = seg_base + SAFETY_SEG_SIZE;
        }

        // --- Cold Path: Safety Transition ---
        // Called ONLY when r_pos_ == r_safety_boundary_ AND data is available.
        BRING_NO_INLINE void handle_safety_transition() noexcept
        {
            const size_t prev = r_safety_idx_;
            const size_t next = (prev + 1) & SAFETY_MASK;

            // Hand-Over-Hand Locking
            // 1. Enter Next (Relaxed): Safe because we confirmed writer presence via availability check.
            q_->safety_counts_[next].reader_count.fetch_add(1, std::memory_order_relaxed);

            // 2. Leave Prev (Release): Signals we are done with the old segment.
            q_->safety_counts_[prev].reader_count.fetch_sub(1, std::memory_order_release);

            r_safety_idx_ = next;
            r_safety_boundary_ += SAFETY_SEG_SIZE;
        }

      public:
        Subscriber() = default;
        ~Subscriber()
        {
            if (q_)
                q_->safety_counts_[r_safety_idx_].reader_count.fetch_sub(1, std::memory_order_release);
        }

        Subscriber(Subscriber &&o) noexcept : q_(o.q_), r_pos_(o.r_pos_), r_cached_limit_(o.r_cached_limit_), r_safety_boundary_(o.r_safety_boundary_), r_safety_idx_(o.r_safety_idx_)
        {
            o.q_ = nullptr;
        }

        Subscriber &operator=(Subscriber &&o) noexcept
        {
            if (this != &o)
            {
                if (q_)
                    q_->safety_counts_[r_safety_idx_].reader_count.fetch_sub(1, std::memory_order_release);
                q_ = o.q_;
                r_pos_ = o.r_pos_;
                r_cached_limit_ = o.r_cached_limit_;
                r_safety_boundary_ = o.r_safety_boundary_;
                r_safety_idx_ = o.r_safety_idx_;
                o.q_ = nullptr;
            }
            return *this;
        }

        BRING_FORCE_INLINE T *poll() noexcept
        {
            if (!q_)
                return nullptr;

            // ---------------------------------------------------------
            // 1. Availability Check (Hierarchical)
            // ---------------------------------------------------------

            // Fast Path: Check against local cache. Zero atomic overhead.
            if (r_pos_ >= r_cached_limit_) [[unlikely]]
            {

                // Warm Path: Check Block Cursor (Shared Cache Line)
                // This line is rarely written to (every BlockSize items).
                // If we are lagging, this check succeeds and we process a full batch.
                size_t block_limit = q_->cursors_->block_pos.load(std::memory_order_acquire);

                if (block_limit > r_pos_)
                {
                    r_cached_limit_ = block_limit;
                }
                else
                {
                    // Hot Path: Check Intra Cursor (Modified Cache Line)
                    // We only steal the cache line from the writer if we are fully caught up.
                    size_t intra_limit = q_->cursors_->intra_pos.load(std::memory_order_acquire);

                    if (intra_limit > r_pos_)
                    {
                        r_cached_limit_ = intra_limit;
                    }
                    else
                    {
                        // Truly Empty
                        return nullptr;
                    }
                }
            }

            // ---------------------------------------------------------
            // 2. Safety Check (Deferred Transition)
            // ---------------------------------------------------------

            // We only check safety boundary if we have confirmed data (r_pos < r_cached_limit).
            // If we hit the boundary, we know the writer is *past* it, so it is safe to enter.
            if (r_pos_ == r_safety_boundary_) [[unlikely]]
            {
                handle_safety_transition();
            }

            // ---------------------------------------------------------
            // 3. Access Data
            // ---------------------------------------------------------
            // Pure Monotonic Indexing -> Physical Mask
            T *val = &q_->buffer_[r_pos_ & MASK];
            r_pos_++;
            return val;
        }
    };

    // =============================================================================================
    // Public API
    // =============================================================================================

    BRING_FORCE_INLINE std::optional<WriteGuard> allocate() noexcept
    {
        // Safety Limit Check (Coarse)
        // Only check when we hit the limit of the current safety segment.
        if (writer_.pos == writer_.safety_limit) [[unlikely]]
        {
            if (!handle_writer_transition())
                return std::nullopt;
        }

        T *ptr = &buffer_[writer_.pos & MASK];
        writer_.pos++;

        // Prepare Hierarchical Update
        // Determine if this write completes a block.
        std::atomic<size_t> *block_ptr = nullptr;
        if ((writer_.pos & BLOCK_MASK) == 0)
        {
            block_ptr = &cursors_->block_pos;
        }

        // Return Guard for in-place construction.
        return WriteGuard(ptr, &cursors_->intra_pos, block_ptr, writer_.pos);
    }

    Subscriber subscribe() noexcept
    {
        // Join at the Tail (latest data) safely.
        size_t snap_pos, seg_idx;

        // OCC Loop: Ensures we don't register in a segment that is being overwritten.
        while (true)
        {
            snap_pos = cursors_->intra_pos.load(std::memory_order_acquire);

            // Map monotonic pos to Safety Segment Index
            seg_idx = (snap_pos >> SAFETY_SHIFT) & SAFETY_MASK;

            // Tentative Register
            safety_counts_[seg_idx].reader_count.fetch_add(1, std::memory_order_seq_cst);

            // Validation: Did the writer lap the buffer while we registered?
            // If (current_pos - snapshot) >= Size, the writer has wrapped around.
            size_t check_pos = cursors_->intra_pos.load(std::memory_order_acquire);
            if (check_pos - snap_pos < Size)
                break;

            // Failed (Writer was too fast): Undo and Retry
            safety_counts_[seg_idx].reader_count.fetch_sub(1, std::memory_order_release);
            BRING_CPU_PAUSE();
        }

        return Subscriber(this, snap_pos, seg_idx);
    }

  private:
    BRING_NO_INLINE bool handle_writer_transition() noexcept
    {
        const size_t next_idx = (writer_.safety_idx + 1) & SAFETY_MASK;

        // Writer Safety: Ensure next segment has no readers.
        // Acquire ensures we see the decrements from readers leaving this segment.
        if (safety_counts_[next_idx].reader_count.load(std::memory_order_acquire) != 0)
        {
            BRING_CPU_PAUSE();
            return false;
        }

        writer_.safety_idx = next_idx;
        writer_.safety_limit += SAFETY_SEG_SIZE;
        return true;
    }
};
