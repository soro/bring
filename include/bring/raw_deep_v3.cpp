#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <type_traits>

template <size_t BufferSize, size_t NumSegments> class RingBuffer {
  static_assert((BufferSize & (BufferSize - 1)) == 0,
                "BufferSize must be a power of two");
  static_assert((NumSegments & (NumSegments - 1)) == 0,
                "NumSegments must be a power of two");
  static_assert(BufferSize >= NumSegments,
                "BufferSize must be at least NumSegments");
  static constexpr size_t SegmentSize = BufferSize / NumSegments;

  struct Header {
    size_t next_entry;
    size_t data_size;
  };

  alignas(64) std::array<std::byte, BufferSize> buffer;
  alignas(64) std::array<std::atomic<uint32_t>, NumSegments> reader_counts;
  alignas(64) std::atomic<size_t> write_position{0};
  alignas(64) std::atomic<size_t> join_segment{0};

  static constexpr size_t buffer_mask = BufferSize - 1;
  static constexpr size_t segment_shift = [] {
    size_t bits = 0;
    for (size_t s = SegmentSize; s > 1; s >>= 1)
      ++bits;
    return bits;
  }();
  static constexpr size_t segment_mask = NumSegments - 1;

  size_t current_write_segment() const {
    return (write_position.load(std::memory_order_relaxed) >> segment_shift) &
           segment_mask;
  }

public:
  class WriteGuard {
    RingBuffer &rb;
    size_t start_pos;
    size_t data_size;
    size_t next_entry_start;

  public:
    WriteGuard(RingBuffer &rb, size_t start, size_t size, size_t next)
        : rb(rb), start_pos(start), data_size(size), next_entry_start(next) {}

    ~WriteGuard() {
      // Write header after data with release semantics
      Header *header = reinterpret_cast<Header *>(
          &rb.buffer[(start_pos + data_size) & buffer_mask]);
      header->next_entry = next_entry_start & buffer_mask;
      header->data_size = data_size;

      std::atomic_thread_fence(std::memory_order_release);
      rb.write_position.store(next_entry_start, std::memory_order_relaxed);
    }

    std::byte *data() { return &rb.buffer[start_pos & buffer_mask]; }
  };

  class ReadHandle {
    RingBuffer &rb;
    size_t read_pos;
    size_t entry_segment;

  public:
    ReadHandle(RingBuffer &rb, size_t pos)
        : rb(rb), read_pos(pos),
          entry_segment((pos >> segment_shift) & segment_mask) {
      rb.reader_counts[entry_segment].fetch_add(1, std::memory_order_relaxed);
    }

    ~ReadHandle() {
      rb.reader_counts[entry_segment].fetch_sub(1, std::memory_order_release);
    }

    std::pair<std::byte *, size_t> get() const {
      Header *header = reinterpret_cast<Header *>(
          &rb.buffer[(read_pos + sizeof(Header)) & buffer_mask]);
      return {&rb.buffer[read_pos & buffer_mask], header->data_size};
    }

    bool next() {
      Header *header = reinterpret_cast<Header *>(
          &rb.buffer[(read_pos + sizeof(Header)) & buffer_mask]);
      size_t next_pos = header->next_entry;

      if (reinterpret_cast<Header *>(&rb.buffer[next_pos & buffer_mask])
              ->data_size == 0)
        return false;

      read_pos = next_pos;
      return true;
    }
  };

  WriteGuard allocate(size_t data_size) {
    const size_t required_size = data_size + sizeof(Header);
    size_t current_pos = write_position.load(std::memory_order_relaxed);
    size_t current_segment = current_write_segment();

    while (true) {
      size_t segment_start = current_segment * SegmentSize;
      size_t segment_offset = current_pos - segment_start;

      if (segment_offset + required_size <= SegmentSize) {
        // Fits in current segment
        size_t next_entry_start = current_pos + required_size;
        Header *next_header =
            reinterpret_cast<Header *>(&buffer[next_entry_start & buffer_mask]);
        std::memset(next_header, 0, sizeof(Header));
        return WriteGuard(*this, current_pos, data_size, next_entry_start);
      }

      // Need to move to next segment
      size_t next_segment = (current_segment + 1) & segment_mask;
      if (reader_counts[next_segment].load(std::memory_order_acquire) != 0)
        throw std::runtime_error("Next segment busy");

      current_pos = (next_segment * SegmentSize);
      current_segment = next_segment;
      join_segment.store(current_segment, std::memory_order_release);
    }
  }

  ReadHandle try_read(size_t read_pos) {
    Header *header =
        reinterpret_cast<Header *>(&buffer[read_pos & buffer_mask]);
    if (header->data_size == 0)
      throw std::runtime_error("No data available");

    return ReadHandle(*this, read_pos);
  }
};