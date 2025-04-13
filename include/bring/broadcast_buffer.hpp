#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <type_traits>

#if defined(__cpp_lib_hardware_interference_size)
static constexpr size_t dest_int_s = std::hardware_destructive_interference_size;
#else
static constexpr size_t dest_int_s = 64;
#endif

template <typename T> struct alignas(dest_int_s) cache_aligned
{
    T value;
};

/*
  Note that this buffer does not in any way ensure alignment of the data written to it. On most modern
  architectures this does not cause any meaningful degradation in performance.
  The exceptions are some ARM architectures and definitely RISC-V. If you need to ensure alignment, you should do so manually.
*/
template <uint64_t BufferSize, uint8_t NumSegments> class BroadcastBuffer
{
    static_assert(std::has_single_bit(BufferSize), "BufferSize must be a power of two");
    static_assert(std::has_single_bit(NumSegments), "NumSegments must be a power of two");
    static_assert(BufferSize >= NumSegments, "BufferSize must be at least NumSegments");

    static constexpr uint64_t segment_size = BufferSize / NumSegments;
    static constexpr uint64_t buffer_mask = BufferSize - 1;
    static constexpr uint64_t segment_shift = std::countr_zero(segment_size);
    static constexpr uint64_t segment_mask = static_cast<uint64_t>(NumSegments) - 1;

    static constexpr size_t padding_size = dest_int_s - 2 * sizeof(size_t);

    static_assert(padding_size >= 0, "PaddingSize must be non-negative");

    alignas(align_of(uint64_t)) std::array<std::byte, BufferSize> buffer;
    // TODO: the size of this padding could probably be optimized
    char _buffer_padding[dest_int_s];
    alignas(dest_int_s) std::array<cache_aligned<std::atomic<uint64_t>>, NumSegments> reader_counts;
    alignas(dest_int_s) std::atomic<uint64_t> current_join_position;
    uint64_t writer_position;
    uint64_t writer_next_segment_boundary;
    char _boundary_lookup_padding[padding_size];
    std::array<uint8_t, NumSegments> next_segment_boundaries;

    void write_header_at(uint64_t pos, uint64_t value)
    {
        *reinterpret_cast<uint64_t *>(buffer.data() + pos) = value;
    }

  public:
    BroadcastBuffer()
    {
        current_join_position.store(0, std::memory_order_seq_cst);
        write_position.store(0, std::memory_order_seq_cst);
        writer_next_segment_boundary = SegmentSize;
        for (size_t i = 0; i < NumSegments; ++i)
        {
            next_segment_boundaries[i] = (i + 1) * SegmentSize;
        }
    }

    class WriteGuard
    {
        size_t header_pos;
        size_t next_entry_header_pos;

      public:
        WriteGuard(size_t header_pos, size_t next_entry_header_pos) : rb(rb), header_pos(header_pos), next_entry_header_pos(next_entry_header_pos) {}

        ~WriteGuard()
        {
            std::atomic_thread_fence(std::memory_order_release);
            write_header_at(header_pos, next_entry_header_pos);
        }

        std::byte *data()
        {
            // TDDO: this is incorrect, because the offset is not in bytes but in size_t
            return buffer.data() + header_pos + sizeof(size_t);
        }
    };

    class BufferEntry
    {
        BroadcastBuffer &rb;
        size_t header_pos;

      public:
        BufferEntry(BroadcastBuffer &rb, size_t *header_pos) : rb(rb), header_pos(header_pos) {}

        // This returns the size of the allocation, *not* the size of the data. It is assumed that the size will be part of the data format.
        size_t allocation_size() const
        {
            return *reinterpret_cast<size_t *>(rb.buffer.data() + header_pos) - header_pos - 1;
        }

        std::byte *data()
        {
            return rb.buffer.data() + header_pos + sizeof(size_t);
        }
    }

    class ReadHandle
    {
        RingBuffer &rb;
        size_t read_pos;
        size_t entry_segment;

      public:
        ReadHandle(RingBuffer &rb, size_t pos) : rb(rb), read_pos(pos), entry_segment(pos >> segment_shift)
        {
            rb.reader_counts[entry_segment].fetch_add(1, std::memory_order_acquire);
        }

        ~ReadHandle()
        {
            rb.reader_counts[entry_segment].fetch_sub(1, std::memory_order_release);
        }

        std::optional<BufferEntry> next()
        {

            return {&rb.buffer[read_pos & buffer_mask], header->data_size};
        }

        bool has_next()
        {
            return *reinterpret_cast<size_t *>(rb.buffer() + read_pos) != 0;
        }
    };

    // DEVNOTE write path mostly done, need to implement read path

    /*
      This notably does not do bounds checking, and if you request enough bytes for the buffer to wrap around,
      horrible things will happen. It is assumed that the user will not attempt attempt such a silly thing...
      To avoid false sharing, you should ensure that the allocated entry size is at minimum
      >= std::destructive_interference_size - sizeof(size_t)
    */
    std::optional<WriteGuard> allocate(size_t num_bytes)
    {
        const size_t new_write_pos = writer_position + num_bytes + sizeof(size_t);

        if (new_write_pos >= writer_next_segment_boundary) [[unlikely]]
        {
            size_t current_segment = (write_position >> segment_shift) & segment_mask;
            const size_t end_segment = ((writer_position + required_size) >>> segment_shift) & segment_mask;
            while (current_segment != end_segment)
            {
                if (reader_counts[current_segment].load(std::memory_order_acquire) == 0)
                {
                    current_segment = (current_segment + 1) & segment_mask;
                }
                else
                {
                    return std::nullopt;
                }
            }
            write_header_at(new_write_pos, 0);
            current_join_position.store(new_write_pos, std::memory_order_release);
            writer_next_segment_boundary = next_segment_boundaries[end_segment];
            return {std::in_place, *this, writer_position, new_write_pos};
        }
        else [[likely]]
        {
            // update the header at next write position to value 0
            write_header_at(new_write_pos, 0);
            return {std::in_place, *this, writer_position, new_write_pos};
        }
    }

    ReadHandle subscribe(size_t read_pos)
    {
        return ReadHandle(*this, current_join_position.load(std::memory_order_acquire));
    }
};