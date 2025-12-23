#ifndef BROADCAST_QUEUE_HPP
#define BROADCAST_QUEUE_HPP

#include <atomic>
#include <array>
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
//                               PLATFORM CONFIGURATION
// =================================================================================================

#if defined(__cpp_lib_hardware_interference_size)
    static constexpr size_t CACHE_LINE_SIZE = std::hardware_destructive_interference_size;
#else
    // Fallback for architectures/compilers that don't support the feature test macro
    static constexpr size_t CACHE_LINE_SIZE = 64;
#endif

// Compiler hints
#if defined(__GNUC__) || defined(__clang__)
    #define FORCE_INLINE __attribute__((always_inline)) inline
    // We use NO_INLINE to preserve I-Cache density of the hot loop.
    // We do NOT use 'cold' because we still want -O3 speed optimization for the transition logic.
    #define NO_INLINE    __attribute__((noinline))
#elif defined(_MSC_VER)
    #define FORCE_INLINE __forceinline
    #define NO_INLINE    __declspec(noinline)
#else
    #define FORCE_INLINE inline
    #define NO_INLINE
#endif

template <typename T>
concept StandardLayout = std::is_standard_layout_v<T>;

// =================================================================================================
//                               INTERNAL STRUCTURES
// =================================================================================================

// Aligned Entry to prevent false sharing between adjacent slots.
// While padding every T to 64 bytes increases memory usage, it guarantees that 
// a writer at index `i` never invalidates the cache line of a reader at `i-1`.
template <StandardLayout T>
struct alignas(CACHE_LINE_SIZE) Entry {
    std::atomic<uint8_t> generation; // Monotonic flag (toggles 0 <-> 1)
    T value;                         // Payload
};

// Tracks active readers in a specific segment.
struct alignas(CACHE_LINE_SIZE) SegmentMetadata {
    std::atomic<uint64_t> reader_count;
};

// =================================================================================================
//                               BROADCAST QUEUE IMPLEMENTATION
// =================================================================================================

template <StandardLayout T, uint32_t QueueSize, uint32_t NumSegments>
struct BroadcastQueue {
    static_assert(std::has_single_bit(QueueSize), "QueueSize must be a power of two");
    static_assert(std::has_single_bit(NumSegments), "NumSegments must be a power of two");
    static_assert(QueueSize >= NumSegments, "QueueSize must be >= NumSegments");

    static constexpr uint32_t SEGMENT_SIZE = QueueSize / NumSegments;
    static constexpr uint32_t SEGMENT_MASK = NumSegments - 1;

    // Precomputed boundaries for efficient comparison
    static constexpr std::array<uint32_t, NumSegments> SEGMENT_BOUNDARIES = []() {
        std::array<uint32_t, NumSegments> boundaries{};
        for (uint32_t i = 0; i < NumSegments; ++i) {
            boundaries[i] = (i + 1) * SEGMENT_SIZE;
        }
        boundaries[NumSegments - 1] = QueueSize;
        return boundaries;
    }();

private:
    alignas(CACHE_LINE_SIZE) std::array<SegmentMetadata, NumSegments> segment_metadata_;
    alignas(CACHE_LINE_SIZE) std::array<Entry<T>, QueueSize> values_;

    // Writer Local State (Isolated on its own cache line)
    struct alignas(CACHE_LINE_SIZE) WriterState {
        uint32_t position;
        uint32_t next_boundary;
        uint8_t generation;      // 0 or 1
        uint16_t current_segment;
    } writer_;

    // Join Metadata (Written by Writer, Read by Subscribers)
    // Layout: [ Generation (16 bit) | Segment (16 bits) ]
    alignas(CACHE_LINE_SIZE) std::atomic<uint32_t> join_metadata_;

    // --- Bit Manipulation Helpers ---
    static constexpr uint32_t pack_metadata(uint8_t gen, uint16_t seg) noexcept {
        return (static_cast<uint32_t>(gen) << 16) | seg;
    }
    static constexpr uint8_t unpack_gen(uint32_t val) noexcept {
        return static_cast<uint8_t>((val >> 16) & 0xFF);
    }
    static constexpr uint16_t unpack_seg(uint32_t val) noexcept {
        return static_cast<uint16_t>(val & 0xFFFF);
    }

public:
    BroadcastQueue() noexcept {
        for (auto& seg : segment_metadata_) {
            seg.reader_count.store(0, std::memory_order_relaxed);
        }
        // Init Entries: Generation 1 (Writer starts at 0)
        for (auto& entry : values_) {
            entry.generation.store(1, std::memory_order_relaxed);
        }

        writer_.position = 0;
        writer_.generation = 0;
        writer_.current_segment = 0;
        writer_.next_boundary = SEGMENT_BOUNDARIES[0];

        join_metadata_.store(pack_metadata(0, 0), std::memory_order_release);
    }

    BroadcastQueue(const BroadcastQueue&) = delete;
    BroadcastQueue& operator=(const BroadcastQueue&) = delete;

    // =============================================================================================
    // Write Guard (RAII for Zero-Copy Writes)
    // =============================================================================================
    class WriteGuard {
        Entry<T>* entry_;
        uint8_t target_gen_;

    public:
        FORCE_INLINE WriteGuard(Entry<T>* e, uint8_t g) : entry_(e), target_gen_(g) {}

        // Commit on destruction
        FORCE_INLINE ~WriteGuard() {
            if (entry_) {
                // Release ensures payload is visible before generation flip
                entry_->generation.store(target_gen_, std::memory_order_release);
            }
        }

        WriteGuard(WriteGuard&& other) noexcept 
            : entry_(other.entry_), target_gen_(other.target_gen_) {
            other.entry_ = nullptr;
        }

        // Zero-Copy Construction
        template <typename... Args>
        void emplace(Args&&... args) {
            std::construct_at(&entry_->value, std::forward<Args>(args)...);
        }
        
        FORCE_INLINE T* data() noexcept { return &entry_->value; }
    };

    // =============================================================================================
    // Subscriber (Reader)
    // =============================================================================================
    class Subscriber {
        friend struct BroadcastQueue;
        
        BroadcastQueue* queue_ = nullptr;
        uint32_t r_pos_ = 0;
        uint32_t r_next_boundary_ = 0;
        uint8_t r_gen_ = 0;
        uint16_t r_seg_ = 0;

        Subscriber(BroadcastQueue* q, uint32_t pos, uint8_t gen, uint16_t seg)
            : queue_(q), r_pos_(pos), r_gen_(gen), r_seg_(seg) {
            r_next_boundary_ = SEGMENT_BOUNDARIES[seg];
        }

        // --- Transition Logic ---
        // Marked NO_INLINE to preserve I-Cache density of the hot poll() loop.
        // NOT marked 'cold' so the compiler still optimizes it for speed (-O3).
        NO_INLINE void handle_transition() noexcept {
            // 1. Branchless Wrap-Around
            const bool wrapped = (r_pos_ == QueueSize);
            r_gen_ ^= static_cast<uint8_t>(wrapped);
            
            // Masking: if wrapped, mask is 0xFF..FF, resets pos to 0. Else mask is 0.
            const uint32_t wrap_mask = -static_cast<int32_t>(wrapped);
            r_pos_ &= ~wrap_mask;

            // 2. Identify Next Segment
            const uint16_t prev_seg = r_seg_;
            const uint16_t next_seg = (prev_seg + 1) & SEGMENT_MASK;

            // 3. Hand-Over-Hand Locking
            // Increment Next (Relaxed ok, barrier below)
            queue_->segment_metadata_[next_seg].reader_count.fetch_add(1, std::memory_order_relaxed);
            // Decrement Prev (AcqRel: Enter Next must happen-before Leave Prev)
            queue_->segment_metadata_[prev_seg].reader_count.fetch_sub(1, std::memory_order_acq_rel);

            // 4. Update State
            r_seg_ = next_seg;
            r_next_boundary_ = SEGMENT_BOUNDARIES[next_seg];
        }

    public:
        Subscriber() = default;

        ~Subscriber() {
            if (queue_) {
                queue_->segment_metadata_[r_seg_].reader_count.fetch_sub(1, std::memory_order_release);
            }
        }

        Subscriber(Subscriber&& other) noexcept 
            : queue_(other.queue_), r_pos_(other.r_pos_), 
              r_next_boundary_(other.r_next_boundary_), 
              r_gen_(other.r_gen_), r_seg_(other.r_seg_) {
            other.queue_ = nullptr;
        }

        Subscriber& operator=(Subscriber&& other) noexcept {
            if (this != &other) {
                if (queue_) {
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
        // Hybrid Poll Strategy
        // -----------------------------------------------------------------------------------------
        FORCE_INLINE T* poll() noexcept {
            if (!queue_) return nullptr;

            // Trace 1: Structural Boundary
            // We USE a branch here and mark it [[unlikely]].
            // Since the pattern is highly predictable (N-1 Not Taken), the CPU
            // speculatively executes the code below (loading the entry) while 
            // verifying this condition. 
            // [[unlikely]] ensures the 'call' instruction is moved out of the hot block.
            if (r_pos_ == r_next_boundary_) [[unlikely]] {
                handle_transition();
            }

            Entry<T>* entry = &queue_->values_[r_pos_];
            const uint8_t entry_gen = entry->generation.load(std::memory_order_acquire);

            // Trace 2: Data Readiness
            // We use BRANCHLESS logic here.
            // Data arrival is unpredictable. A branch here would mispredict 
            // exactly when we care most (when data arrives), causing a pipeline flush (~20 cycles).
            // Masking converts control dependency to data dependency.
            
            const bool ready = (entry_gen == r_gen_);
            
            // Mask: -1 (0xFF..) if ready, 0 otherwise
            const uintptr_t mask = -static_cast<uintptr_t>(ready);

            // Conditional Advance
            r_pos_ += static_cast<uint32_t>(ready);

            // Conditional Return (Masking the pointer itself)
            return reinterpret_cast<T*>(reinterpret_cast<uintptr_t>(&entry->value) & mask);
        }
    };

    // =============================================================================================
    // Public API
    // =============================================================================================

    Subscriber subscribe() noexcept {
        uint32_t snap_a, snap_b;
        uint16_t seg;

        // OCC Retry Loop: Handles race where writer laps us during registration
        while (true) {
            // 1. Snapshot A (Acquire)
            snap_a = join_metadata_.load(std::memory_order_acquire);
            seg = unpack_seg(snap_a);

            // 2. Tentatively Register
            // SeqCst ensures this Store is ordered before the subsequent Load (Snapshot B)
            segment_metadata_[seg].reader_count.fetch_add(1, std::memory_order_seq_cst);

            // 3. Snapshot B (Acquire)
            snap_b = join_metadata_.load(std::memory_order_acquire);

            // 4. Validate
            if (snap_a == snap_b) {
                break; // Success
            }

            // Failure: Undo and Retry
            segment_metadata_[seg].reader_count.fetch_sub(1, std::memory_order_release);
        }

        uint8_t gen = unpack_gen(snap_a);
        uint32_t start_pos = static_cast<uint32_t>(seg) * SEGMENT_SIZE;
        return Subscriber(this, start_pos, gen, seg);
    }

    FORCE_INLINE std::optional<WriteGuard> allocate() noexcept {
        // Boundary Check: [[unlikely]] moves the function call away
        if (writer_.position == writer_.next_boundary) [[unlikely]] {
            if (!handle_writer_transition()) {
                return std::nullopt; // Queue Full
            }
        }

        Entry<T>* entry = &values_[writer_.position];
        writer_.position++;
        return WriteGuard(entry, writer_.generation);
    }

private:
    // Outlined transition logic, optimized for speed (-O3)
    NO_INLINE bool handle_writer_transition() noexcept {
        const uint16_t next_seg = (writer_.current_segment + 1) & SEGMENT_MASK;

        // Check availability (Acquire syncs with Reader Release/AcqRel)
        if (segment_metadata_[next_seg].reader_count.load(std::memory_order_acquire) != 0) {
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
