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
    static constexpr size_t CACHE_LINE_SIZE = 64;
#endif

// Compiler hints
#if defined(__GNUC__) || defined(__clang__)
    #define FORCE_INLINE __attribute__((always_inline)) inline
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

// OPTIMIZATION 1: Use size_t (64-bit) for generation.
template <StandardLayout T>
struct alignas(CACHE_LINE_SIZE) Entry {
    std::atomic<size_t> generation; 
    T value;
};

struct alignas(CACHE_LINE_SIZE) SegmentMetadata {
    std::atomic<uint64_t> reader_count;
};

// =================================================================================================
//                               BROADCAST QUEUE IMPLEMENTATION
// =================================================================================================

template <StandardLayout T, size_t QueueSize, size_t NumSegments>
struct BroadcastQueue {
    static_assert(std::has_single_bit(QueueSize), "QueueSize must be a power of two");
    static_assert(std::has_single_bit(NumSegments), "NumSegments must be a power of two");
    static_assert(QueueSize >= NumSegments, "QueueSize must be >= NumSegments");

    static constexpr size_t SEGMENT_SIZE = QueueSize / NumSegments;
    static constexpr size_t SEGMENT_MASK = NumSegments - 1;

    // Precomputed boundaries for efficient comparison
    static constexpr std::array<size_t, NumSegments> SEGMENT_BOUNDARIES = []() {
        std::array<size_t, NumSegments> boundaries{};
        for (size_t i = 0; i < NumSegments; ++i) {
            boundaries[i] = (i + 1) * SEGMENT_SIZE;
        }
        boundaries[NumSegments - 1] = QueueSize;
        return boundaries;
    }();

private:
    alignas(CACHE_LINE_SIZE) std::array<SegmentMetadata, NumSegments> segment_metadata_;
    alignas(CACHE_LINE_SIZE) std::array<Entry<T>, QueueSize> values_;

    struct alignas(CACHE_LINE_SIZE) WriterState {
        size_t position;
        size_t next_boundary;
        size_t generation;
        size_t current_segment;
    } writer_;

    alignas(CACHE_LINE_SIZE) std::atomic<uint32_t> join_metadata_;

    static constexpr uint32_t pack_metadata(size_t gen, size_t seg) noexcept {
        return (static_cast<uint32_t>(gen) << 16) | static_cast<uint32_t>(seg);
    }
    static constexpr size_t unpack_gen(uint32_t val) noexcept {
        return static_cast<size_t>((val >> 16) & 0xFF);
    }
    static constexpr size_t unpack_seg(uint32_t val) noexcept {
        return static_cast<size_t>(val & 0xFFFF);
    }

public:
    BroadcastQueue() noexcept {
        for (auto& seg : segment_metadata_) {
            seg.reader_count.store(0, std::memory_order_relaxed);
        }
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

    class WriteGuard {
        Entry<T>* entry_;
        size_t target_gen_;

    public:
        FORCE_INLINE WriteGuard(Entry<T>* e, size_t g) : entry_(e), target_gen_(g) {}

        FORCE_INLINE ~WriteGuard() {
            if (entry_) {
                entry_->generation.store(target_gen_, std::memory_order_release);
            }
        }

        WriteGuard(WriteGuard&& other) noexcept 
            : entry_(other.entry_), target_gen_(other.target_gen_) {
            other.entry_ = nullptr;
        }

        template <typename... Args>
        void emplace(Args&&... args) {
            std::construct_at(&entry_->value, std::forward<Args>(args)...);
        }
        
        FORCE_INLINE T* data() noexcept { return &entry_->value; }
    };

    class Subscriber {
        friend struct BroadcastQueue;
        
        BroadcastQueue* queue_ = nullptr;
        
        // OPTIMIZATION 2: Native Width Local Variables.
        size_t r_pos_ = 0;
        size_t r_segment_boundary_ = 0; // Renamed from r_next_boundary_
        size_t r_gen_ = 0;
        size_t r_seg_ = 0;

        Subscriber(BroadcastQueue* q, size_t pos, size_t gen, size_t seg)
            : queue_(q), r_pos_(pos), r_gen_(gen), r_seg_(seg) {
            // Initialize boundary to the end of the current segment (start of next)
            r_segment_boundary_ = SEGMENT_BOUNDARIES[seg];
        }

                NO_INLINE void handle_transition() noexcept {
                    // 1. Identify Segments
                    const size_t prev_seg = r_seg_;
                    const size_t next_seg = (prev_seg + 1) & SEGMENT_MASK;
        
                    // 2. Hand-Over-Hand Locking
                    // We perform this AFTER we have proven the writer is here (via poll success).
                    queue_->segment_metadata_[next_seg].reader_count.fetch_add(1, std::memory_order_relaxed);
                    
                    // Release the old segment. AcqRel ensures the Add happens before the Sub.
                    queue_->segment_metadata_[prev_seg].reader_count.fetch_sub(1, std::memory_order_acq_rel);
        
                    // 3. Update Local State
                    r_seg_ = next_seg;
                    
                    // Update boundary to the start of the NEXT segment.
                    r_segment_boundary_ += SEGMENT_SIZE;
                    if (r_segment_boundary_ == QueueSize) r_segment_boundary_ = 0;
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
              r_segment_boundary_(other.r_segment_boundary_), 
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
                r_segment_boundary_ = other.r_segment_boundary_;
                r_gen_ = other.r_gen_;
                r_seg_ = other.r_seg_;
                other.queue_ = nullptr;
            }
            return *this;
        }

        FORCE_INLINE T* poll() noexcept {
            if (!queue_) return nullptr;

            // 1. Critical Path: Load & Check
            Entry<T>* entry = &queue_->values_[r_pos_];
            const size_t entry_gen = entry->generation.load(std::memory_order_acquire);

            if (entry_gen != r_gen_) {
                return nullptr; // Data not ready
            }

            // --- SUCCESS PATH ---
            
            // 2. Boundary Check (The User's Optimization)
            // We use [[unlikely]] because this executes once every SEGMENT_SIZE items.
            if (r_pos_ == r_segment_boundary_) [[unlikely]] {
                handle_transition();
            }

            // 3. Advance & Wrap (Branchless)
            r_pos_++;
            
            // Efficient branchless wrap-around:
            const bool wrapped = (r_pos_ == QueueSize);
            r_pos_ &= -static_cast<size_t>(!wrapped);
            
            // Flip generation bit only if wrapped
            r_gen_ ^= static_cast<size_t>(wrapped);

            return &entry->value;
        }
    };

    Subscriber subscribe() noexcept {
        uint32_t snap_a, snap_b;
        size_t seg;

        while (true) {
            snap_a = join_metadata_.load(std::memory_order_acquire);
            seg = unpack_seg(snap_a);
            segment_metadata_[seg].reader_count.fetch_add(1, std::memory_order_seq_cst);
            snap_b = join_metadata_.load(std::memory_order_acquire);
            if (snap_a == snap_b) {
                break;
            }
            segment_metadata_[seg].reader_count.fetch_sub(1, std::memory_order_release);
        }

        size_t gen = unpack_gen(snap_a);
        size_t start_pos = seg * SEGMENT_SIZE;
        return Subscriber(this, start_pos, gen, seg);
    }

    FORCE_INLINE std::optional<WriteGuard> allocate() noexcept {
        if (writer_.position == writer_.next_boundary) [[unlikely]] {
            if (!handle_writer_transition()) {
                return std::nullopt; 
            }
        }

        Entry<T>* entry = &values_[writer_.position];
        writer_.position++;
        return WriteGuard(entry, writer_.generation);
    }

private:
    NO_INLINE bool handle_writer_transition() noexcept {
        const size_t next_seg = (writer_.current_segment + 1) & SEGMENT_MASK;

        if (segment_metadata_[next_seg].reader_count.load(std::memory_order_acquire) != 0) {
            return false;
        }

        writer_.current_segment = next_seg;
        writer_.next_boundary = SEGMENT_BOUNDARIES[next_seg];

        const bool wrapped = (next_seg == 0);
        writer_.generation ^= static_cast<size_t>(wrapped);
        
        const size_t wrap_mask = -static_cast<intptr_t>(wrapped);
        writer_.position &= ~wrap_mask;

        const uint32_t new_meta = pack_metadata(writer_.generation, writer_.current_segment);
        join_metadata_.store(new_meta, std::memory_order_release);
        return true;
    }
};

#endif // BROADCAST_QUEUE_HPP
