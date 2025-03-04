#include <array>
#include <atomic>
#include <cstddef>
#include <cstring>
#include <thread>

namespace detail {
template <size_t N> static constexpr size_t log2() {
  static_assert((N & (N - 1)) == 0, "N must be power of two");
  size_t count = 0;
  for (size_t i = N; i > 1; i >>= 1)
    ++count;
  return count;
}

template <typename T> struct CacheLinePadded {
  alignas(64) T value;
};
} // namespace detail

template <size_t BufferSize, size_t NumSegments> class RingBuffer {
  struct EntryHeader {
    std::atomic<char *> next_entry;
  };

  struct alignas(64) SegmentControl {
    std::atomic<size_t> reader_count{0};
    std::atomic<uint64_t> valid_for_generation{0};
    std::atomic<char *> first_entry{nullptr};
  };

  static_assert(std::has_single_bit(NumSegments),
                "NumSegments must be power of two");
  static_assert(std::has_single_bit(BufferSize),
                "BufferSize must be power of two");

  static_assert(std::countl_zero(NumSegments) - std::countl_zero(BufferSize) >
                    3,
                "Unreasonably large number of segments relative to buffer size")

      static_assert(BufferSize % NumSegments == 0,
                    "BufferSize must be divisible by NumSegments");

  static constexpr size_t kSegmentSize = BufferSize / NumSegments;
  static constexpr size_t kSegmentShift = detail::log2<kSegmentSize>();
  static constexpr size_t kSegmentsMask = NumSegments - 1;

  // Main buffer storage
  alignas(64) std::array<std::byte, BufferSize> buffer_;

  // Control structures with cache line padding
  // TODO: Refactor the cache line padding here as in my other library
  alignas(64) std::array<SegmentControl, NumSegments> segments_;
  detail::CacheLinePadded<std::atomic<uint64_t>> reader_join_offset_{0};
  detail::CacheLinePadded<std::atomic<*std::byte>> write_pos_{buffer_.data()};
  detail::CacheLinePadded<std::atomic<size_t>> current_segment_{0};

public:
  // Maybe the writer should just maintain a head join location directly when it
  // enters a new segment? The reader then just has to recheck whether the head
  // join location and generation changed. Both can be maintained in the same
  // variable. If the generation is the same but location different, that is
  // fine, as it can't have lapped
  class Reader {
    RingBuffer &buffer_;
    char *current_entry_;
    size_t current_segment_;
    uint64_t generation_;

    static size_t ptr_to_segment(const RingBuffer &rb, const char *ptr) {
      return ((ptr - rb.buffer_.data()) >> rb.kSegmentShift) & rb.kSegmentsMask;
    }

  public:
    explicit Reader(RingBuffer &buf) : buffer_(buf) {
      while (true) {
        // Get current generation atomically
        generation_ =
            buf.current_generation_.value.load(std::memory_order_acquire);

        // Find highest index segment with matching generation
        size_t selected = NumSegments - 1;
        for (; selected > 0; --selected) {
          if (buf.segments_[selected].valid_for_generation.load(
                  std::memory_order_relaxed) == generation_) {
            break;
          }
        }

        auto &seg = buf.segments_[selected];
        seg.reader_count.fetch_add(1, std::memory_order_acq_rel);

        // Re-check generation after acquiring reader count
        const uint64_t current_gen =
            buf.current_generation_.value.load(std::memory_order_acquire);
        if (current_gen == generation_) {
          current_segment_ = selected;
          current_entry_ = seg.first_entry.load(std::memory_order_acquire);
          break;
        }

        // Generation changed, retry
        seg.reader_count.fetch_sub(1, std::memory_order_acq_rel);
        std::this_thread::yield();
      }
    }

    ~Reader() {
      buffer_.segments_[current_segment_].reader_count.fetch_sub(
          1, std::memory_order_acq_rel);
    }

    bool read(void *data, size_t data_size) {
      constexpr size_t kHeaderSize = sizeof(EntryHeader);

      while (true) {
        char *entry = current_entry_;
        if (!entry)
          return false;

        const size_t entry_segment = ptr_to_segment(buffer_, entry);
        if (entry_segment != current_segment_) {
          buffer_.segments_[current_segment_].reader_count.fetch_sub(
              1, std::memory_order_acq_rel);
          current_segment_ = entry_segment;
          buffer_.segments_[current_segment_].reader_count.fetch_add(
              1, std::memory_order_acq_rel);
        }

        EntryHeader *header = reinterpret_cast<EntryHeader *>(entry);
        // Reorder the loading of the current segment here
        char *next_entry = header->next_entry.load(std::memory_order_acquire);

        if (!next_entry) {
          std::this_thread::yield();
          continue;
        }

        if (data_size > kSegmentSize - kHeaderSize) {
          return false;
        }

        // This should definitely not memcopy but return a ptr to the data
        std::memcpy(data, entry + kHeaderSize, data_size);
        current_entry_ = next_entry;
        return true;
      }
    }
  };

  Reader create_reader() { return Reader(*this); }

  // This should return a smart pointer that references a memory location and
  // does the appropriate writes once it gets deallocated, i.e. the user is done
  // writing otherwise this incurs an extra copy
  bool write(const void *data, size_t data_size) {
    constexpr size_t kHeaderSize = sizeof(EntryHeader);
    const size_t required_space = kHeaderSize + data_size;
    if (required_space > kSegmentSize)
      return false;

    char *current_write_pos = write_pos_.value.load(std::memory_order_relaxed);
    size_t current_segment =
        current_segment_.value.load(std::memory_order_relaxed);

    const char *segment_end =
        buffer_.data() + ((current_segment + 1) << kSegmentShift);

    if (current_write_pos + required_space > segment_end) {
      const size_t next_segment = (current_segment + 1) & kSegmentsMask;
      SegmentControl &next_control = segments_[next_segment];

      if (next_control.reader_count.load(std::memory_order_acquire) != 0) {
        return false;
      }

      // Update generation when wrapping around the entire buffer
      if (next_segment == 0) {
        current_generation_.value.fetch_add(1, std::memory_order_release);
      }

      current_segment_.value.store(next_segment, std::memory_order_relaxed);

      char *next_segment_start =
          buffer_.data() + (next_segment << kSegmentShift);
      current_write_pos = next_segment_start;
      write_pos_.value.store(current_write_pos, std::memory_order_relaxed);

      // Mark segment as valid for current generation
      const uint64_t current_gen =
          current_generation_.value.load(std::memory_order_relaxed);
      next_control.valid_for_generation.store(current_gen,
                                              std::memory_order_release);
      next_control.first_entry.store(current_write_pos,
                                     std::memory_order_release);
    }

    char *next_entry = current_write_pos + required_space;
    EntryHeader *next_header = reinterpret_cast<EntryHeader *>(next_entry);
    // this needs to be release, and there needs to be a fence between this and
    // the actual data write
    next_header->next_entry.store(nullptr, std::memory_order_relaxed);

    std::memcpy(current_write_pos + kHeaderSize, data, data_size);

    EntryHeader *current_header =
        reinterpret_cast<EntryHeader *>(current_write_pos);
    current_header->next_entry.store(next_entry, std::memory_order_release);

    write_pos_.value.store(next_entry, std::memory_order_release);
    return true;
  }
};
