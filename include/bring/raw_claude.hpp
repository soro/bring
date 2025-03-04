#include <atomic>
#include <cstdint>
#include <memory>
#include <bit>
#include <array>
#include <cassert>

template<size_t BufferSize, size_t SegmentCount>
class RingBuffer {
    static_assert(std::has_single_bit(BufferSize), "Buffer size must be a power of 2");
    static_assert(std::has_single_bit(SegmentCount), "Segment count must be a power of 2");
    static_assert(BufferSize >= SegmentCount, "Buffer must be at least as large as segment count");

private:
    static constexpr size_t SEGMENT_SIZE = BufferSize / SegmentCount;
    static constexpr size_t BUFFER_MASK = BufferSize - 1;
    static constexpr size_t SEGMENT_MASK = SegmentCount - 1;
    static constexpr size_t SEGMENT_SHIFT = std::countr_zero(SEGMENT_SIZE);

    // Memory alignment for cache line size to prevent false sharing
    alignas(64) std::array<std::atomic<uint32_t>, SegmentCount> segment_readers_{};
    alignas(64) std::atomic<uint64_t> write_position_{1}; // Start at 1 to handle initialization
    alignas(64) uint8_t buffer_[BufferSize]{};

    struct EntryHeader {
        uint64_t next_offset;  // Offset to the next entry
        uint32_t size;        // Size of the payload
    };

public:
    class WriteGuard {
    private:
        RingBuffer& buffer_;
        uint8_t* write_ptr_;
        uint64_t next_offset_;

    public:
        WriteGuard(RingBuffer& buffer, uint8_t* write_ptr, uint64_t next_offset)
            : buffer_(buffer), write_ptr_(write_ptr), next_offset_(next_offset) {}

        WriteGuard(const WriteGuard&) = delete;
        WriteGuard& operator=(const WriteGuard&) = delete;

        uint8_t* data() { return write_ptr_ + sizeof(EntryHeader); }

        ~WriteGuard() {
            EntryHeader* header = reinterpret_cast<EntryHeader*>(write_ptr_);
            std::atomic_thread_fence(std::memory_order_release);
            header->next_offset = next_offset_;
        }
    };

    RingBuffer() {
        // Initialize all segments with zero readers
        for (auto& readers : segment_readers_) {
            readers.store(0, std::memory_order_relaxed);
        }
    }

    WriteGuard allocate(size_t size) {
        const size_t total_size = size + sizeof(EntryHeader);
        uint64_t current_pos = write_position_.load(std::memory_order_acquire);
        
        while (true) {
            uint64_t end_pos = current_pos + total_size;
            uint32_t current_segment = (current_pos >> SEGMENT_SHIFT) & SEGMENT_MASK;
            uint32_t end_segment = (end_pos >> SEGMENT_SHIFT) & SEGMENT_MASK;

            // Check if we need to acquire new segments
            if (current_segment != end_segment) {
                // We need to check all segments we'll write to
                for (uint32_t seg = current_segment; seg != end_segment; seg = (seg + 1) & SEGMENT_MASK) {
                    while (segment_readers_[seg].load(std::memory_order_acquire) > 0) {
                        // Busy wait if there are readers in the segment
                        std::this_thread::yield();
                    }
                }
            }

            // Try to update write position
            uint64_t new_pos = end_pos;
            if (write_position_.compare_exchange_strong(current_pos, new_pos,
                                                      std::memory_order_release,
                                                      std::memory_order_relaxed)) {
                // Success - we can now write to the buffer
                uint8_t* write_ptr = &buffer_[current_pos & BUFFER_MASK];
                
                // Zero out the next entry's start to indicate in-flight write
                uint8_t* next_entry = &buffer_[new_pos & BUFFER_MASK];
                std::atomic_ref<uint64_t>(*reinterpret_cast<uint64_t*>(next_entry))
                    .store(0, std::memory_order_release);

                return WriteGuard(*this, write_ptr, new_pos);
            }
        }
    }

    class ReadIterator {
    private:
        RingBuffer& buffer_;
        uint64_t current_pos_;
        uint32_t current_segment_;
        
    public:
        ReadIterator(RingBuffer& buffer, uint64_t start_pos)
            : buffer_(buffer)
            , current_pos_(start_pos)
            , current_segment_((start_pos >> buffer_.SEGMENT_SHIFT) & buffer_.SEGMENT_MASK) {
            // Increment reader count for initial segment
            buffer_.segment_readers_[current_segment_].fetch_add(1, std::memory_order_acquire);
        }

        ~ReadIterator() {
            // Decrement reader count when done
            buffer_.segment_readers_[current_segment_].fetch_sub(1, std::memory_order_release);
        }

        std::pair<const uint8_t*, size_t> read() {
            uint8_t* entry_ptr = &buffer_.buffer_[current_pos_ & BUFFER_MASK];
            const EntryHeader* header = reinterpret_cast<const EntryHeader*>(entry_ptr);
            
            // Check if we've reached an in-flight write
            if (header->next_offset == 0) {
                return {nullptr, 0};
            }

            std::atomic_thread_fence(std::memory_order_acquire);
            
            // Check if we need to move to next segment
            uint32_t next_segment = (header->next_offset >> SEGMENT_SHIFT) & SEGMENT_MASK;
            if (next_segment != current_segment_) {
                buffer_.segment_readers_[next_segment].fetch_add(1, std::memory_order_acquire);
                buffer_.segment_readers_[current_segment_].fetch_sub(1, std::memory_order_release);
                current_segment_ = next_segment;
            }

            current_pos_ = header->next_offset;
            return {entry_ptr + sizeof(EntryHeader), header->size};
        }
    };

    ReadIterator createReader() {
        return ReadIterator(*this, write_position_.load(std::memory_order_acquire));
    }
};