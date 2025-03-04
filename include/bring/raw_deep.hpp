#include <atomic>
#include <array>
#include <cstddef>
#include <cstring>
#include <thread>

template<size_t BufferSize>
class RingBuffer {
    struct EntryHeader {
        std::atomic<char*> next_entry;
    };

    struct SegmentControl {
        std::atomic<size_t> reader_count{0};
        std::atomic<size_t> generation{0};
        std::atomic<char*> first_entry{nullptr};
    };

    static constexpr size_t kNumSegments = 64;
    static_assert((kNumSegments & (kNumSegments - 1)) == 0, "kNumSegments must be power of two");
    static_assert(BufferSize % kNumSegments == 0, "BufferSize must be divisible by kNumSegments");
    static constexpr size_t kSegmentSize = BufferSize / kNumSegments;

    alignas(64) std::array<char, BufferSize> buffer_;
    alignas(64) std::array<SegmentControl, kNumSegments> segments_;
    alignas(64) std::atomic<char*> write_pos_{buffer_.data()};
    alignas(64) std::atomic<size_t> current_segment_{0};

public:
    class Reader {
        RingBuffer& buffer_;
        char* current_entry_;
        size_t current_segment_;

    public:
        explicit Reader(RingBuffer& buf) : buffer_(buf) {
            size_t max_gen = 0;
            size_t selected = 0;
            
            for (size_t i = 0; i < kNumSegments; ++i) {
                size_t gen = buffer_.segments_[i].generation.load(std::memory_order_relaxed);
                if (gen > max_gen) {
                    max_gen = gen;
                    selected = i;
                }
            }

            auto& seg = buffer_.segments_[selected];
            seg.reader_count.fetch_add(1, std::memory_order_acq_rel);
            current_segment_ = selected;
            current_entry_ = seg.first_entry.load(std::memory_order_acquire);
        }

        ~Reader() {
            buffer_.segments_[current_segment_].reader_count.fetch_sub(1, std::memory_order_acq_rel);
        }

        bool read(void* data, size_t data_size) {
            while (true) {
                char* entry = current_entry_;
                if (!entry) return false;

                // Check if we crossed segment boundary
                const size_t entry_segment = ((entry - buffer_.buffer_.data()) / kSegmentSize) % kNumSegments;
                if (entry_segment != current_segment_) {
                    buffer_.segments_[current_segment_].reader_count.fetch_sub(1, std::memory_order_acq_rel);
                    current_segment_ = entry_segment;
                    buffer_.segments_[current_segment_].reader_count.fetch_add(1, std::memory_order_acq_rel);
                }

                EntryHeader* header = reinterpret_cast<EntryHeader*>(entry);
                char* next_entry = header->next_entry.load(std::memory_order_acquire);

                if (!next_entry) {
                    std::this_thread::yield();
                    continue;
                }

                if (data_size > kSegmentSize - sizeof(EntryHeader)) {
                    return false;
                }

                std::memcpy(data, entry + sizeof(EntryHeader), data_size);
                current_entry_ = next_entry;
                return true;
            }
        }
    };

    Reader create_reader() { return Reader(*this); }

    bool write(const void* data, size_t data_size) {
        constexpr size_t kHeaderSize = sizeof(EntryHeader);
        const size_t required_space = kHeaderSize + data_size;
        if (required_space > kSegmentSize) return false;

        char* current_write_pos = write_pos_.load(std::memory_order_relaxed);
        size_t current_segment = current_segment_.load(std::memory_order_relaxed);

        const char* segment_end = buffer_.data() + (current_segment + 1) * kSegmentSize;
        if (current_write_pos + required_space > segment_end) {
            const size_t next_segment = (current_segment + 1) % kNumSegments;
            SegmentControl& next_control = segments_[next_segment];
            
            if (next_control.reader_count.load(std::memory_order_acquire) != 0) {
                return false;
            }

            next_control.generation.fetch_add(1, std::memory_order_relaxed);
            current_segment_.store(next_segment, std::memory_order_relaxed);
            
            char* next_segment_start = buffer_.data() + next_segment * kSegmentSize;
            current_write_pos = next_segment_start;
            write_pos_.store(current_write_pos, std::memory_order_relaxed);
            
            next_control.first_entry.store(current_write_pos, std::memory_order_release);
        }

        char* next_entry = current_write_pos + required_space;
        EntryHeader* next_header = reinterpret_cast<EntryHeader*>(next_entry);
        next_header->next_entry.store(nullptr, std::memory_order_relaxed);

        std::memcpy(current_write_pos + kHeaderSize, data, data_size);

        EntryHeader* current_header = reinterpret_cast<EntryHeader*>(current_write_pos);
        current_header->next_entry.store(next_entry, std::memory_order_release);

        write_pos_.store(next_entry, std::memory_order_release);
        return true;
    }
};