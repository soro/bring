#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstring>
#include <memory>
#include <new>
#include <optional>
#include <type_traits>
#include <utility>

#if defined(__cpp_lib_hardware_interference_size)
static constexpr size_t dest_int_s = std::hardware_destructive_interference_size;
#else
static constexpr size_t dest_int_s = 64;
#endif

#if defined(__GNUC__) || defined(__clang__)
#define FORCE_INLINE __attribute__((always_inline)) inline
#elif defined(_MSC_VER)
#define FORCE_INLINE __forceinline
#else
#define FORCE_INLINE inline
#endif

template <typename T>
concept trivially_copyable = std::is_trivially_copyable_v<T>;

template <typename T>
concept standard_layout = std::is_standard_layout_v<T>;

template <standard_layout T> struct alignas(dest_int_s) Entry
{
    std::atomic<uint8_t> generation;
    T value;
};

struct alignas(dest_int_s) SegmentMetadata
{
    std::atomic<uint64_t> reader_count;
};

/*
    This is an SPMC broadcast queue. Consumers all receive the same data, hence the "Broadcast".
    It is not overwriting.
*/
template <standard_layout T, uint32_t QueueSize, uint8_t NumSegments> struct BroadcastQueue
{
    static_assert(std::has_single_bit(QueueSize), "QueueSize must be a power of two");
    static_assert(std::has_single_bit(NumSegments), "NumSegments must be a power of two");

    static constexpr uint32_t index_mask = QueueSize - 1;
    static constexpr uint32_t segment_size = QueueSize / NumSegments;
    static constexpr uint32_t segment_shift = std::countr_zero(segment_size);
    static constexpr uint8_t segment_mask = NumSegments - 1;
    static constexpr std::array<uint32_t, NumSegments> segment_boundaries = []()
    {
        std::array<uint32_t, NumSegments> boundaries;
        for (uint8_t i = 0; i < NumSegments; ++i)
        {
            boundaries[i] = (i + 1) * segment_size;
        }
        return boundaries;
    }();
    static constexpr uint8_t extract_current_segment(uint16_t value) noexcept
    {
        return value & ((1 << 8) - 1);
    };
    static constexpr uint8_t extract_writer_generation(uint16_t value) noexcept
    {
        return (value >> 8) & 1;
    };
    static constexpr uint8_t position_to_segment(uint32_t position) noexcept
    {
        return static_cast<uint8_t>(position >> segment_shift) & segment_mask;
    };

  private:
    alignas(dest_int_s) std::array<SegmentMetadata, NumSegments> segment_metadata;
    std::array<Entry<T>, QueueSize> values;
    char _writer_var_padding[dest_int_s];
    uint32_t writer_position;
    uint32_t writer_next_segment_boundary;
    uint8_t writer_generation;
    uint8_t writer_current_segment;
    char _shared_var_padding[dest_int_s];
    // This combines current segment and generation into a single atomic, to be updated when write segment changes
    alignas(dest_int_s) std::atomic<uint16_t> join_metadata;

  public:
    BroadcastQueue() noexcept : writer_position(0), writer_next_segment_boundary(segment_boundaries[0]), writer_generation(0), writer_current_segment(0)
    {
        for (uint8_t i = 0; i < NumSegments; ++i)
        {
            segment_metadata[i].reader_count.store(0, std::memory_order_release);
        }
        join_metadata.store(0, std::memory_order_release);
    }

    BroadcastQueue(const BroadcastQueue &) = delete;
    BroadcastQueue(BroadcastQueue &&) = delete;
    BroadcastQueue &operator=(const BroadcastQueue &) = delete;
    BroadcastQueue &operator=(BroadcastQueue &&) = delete;

    friend class Subscriber;
    friend class WriteGuard;
    class Subscriber
    {
      private:
        BroadcastQueue *queue;
        uint32_t read_position;
        uint32_t next_segment_boundary;
        uint8_t read_generation;

      public:
        Subscriber(BroadcastQueue *queue, uint32_t read_position, uint32_t read_generation)
            : queue(queue), read_position(read_position), next_segment_boundary((position_to_segment(read_position) + 1) * segment_size), read_generation(read_generation)
        {
        }

        ~Subscriber()
        {
            const uint8_t current_segment = position_to_segment(read_position);
            queue->segment_metadata[current_segment].reader_count.fetch_sub(1, std::memory_order_release);
        }

        Subscriber(const Subscriber &) = delete;
        Subscriber(Subscriber &&) = delete;
        Subscriber &operator=(const Subscriber &) = delete;
        Subscriber &operator=(Subscriber &&) = delete;

        FORCE_INLINE T *poll() noexcept
        {
            if (read_position == next_segment_boundary) [[unlikely]]
            {
                const uint8_t current_segment = position_to_segment(read_position);
                const uint8_t previous_segment = position_to_segment(read_position - 1);
                queue->segment_metadata[current_segment].reader_count.fetch_add(1, std::memory_order_release);
                queue->segment_metadata[previous_segment].reader_count.fetch_sub(1, std::memory_order_release);
                next_segment_boundary = segment_boundaries[current_segment];
                if (next_segment_boundary == 0) [[unlikely]]
                {
                    read_generation ^= 1;
                    read_position = 0;
                }
            }
            Entry<T> *entry = &queue->values[read_position];
            if (entry->generation.load(std::memory_order_acquire) == read_generation) [[likely]]
            {
                return &entry->value;
            }
            else [[unlikely]]
            {
                return nullptr;
            }
        }
    };

    class WriteGuard
    {
      private:
        uint8_t guard_generation;
        Entry<T> *entry;

      public:
        WriteGuard(uint8_t guard_generation, Entry<T> *entry) : guard_generation(guard_generation), entry(entry) {}

        ~WriteGuard()
        {
            entry->generation.store(guard_generation, std::memory_order_release);
        }

        WriteGuard(const WriteGuard &) = delete;
        WriteGuard(WriteGuard &&) = delete;
        WriteGuard &operator=(const WriteGuard &) = delete;
        WriteGuard &operator=(WriteGuard &&) = delete;

        template <typename... Args> void emplace(Args &&...args)
        {
            std::construct_at(&entry->value, std::forward<Args>(args)...);
        }

        void insert(const T &value) noexcept
            requires(trivially_copyable<T>)
        {
            std::memcpy(&entry->value, &value, sizeof(T));
        }

        void insert(const T &value)
            requires(!trivially_copyable<T>)
        {
            entry->value = value;
        }

        T *data() noexcept
        {
            return &entry->value;
        }
    };

    Subscriber subscribe() noexcept
    {
        const auto current_metadata = join_metadata.load(std::memory_order_acquire);
        const uint8_t current_generation = extract_writer_generation(current_metadata);
        const uint8_t current_segment = extract_current_segment(current_metadata);
        // If the writer were able to lap the entire queue between the fetch above and this update,
        // it could stall out the reader for one entire lap. Practically, that is impossible.
        segment_metadata[current_segment].reader_count.fetch_add(1, std::memory_order_release);
        auto read_position = static_cast<uint32_t>(current_segment) * segment_size;
        return {this, read_position, current_generation};
    }

    FORCE_INLINE std::optional<WriteGuard> allocate() noexcept
    {
        if (writer_position == writer_next_segment_boundary) [[unlikely]]
        {
            const uint8_t next_segment = (writer_current_segment + 1) & segment_mask;
            if (segment_metadata[next_segment].reader_count.load(std::memory_order_acquire) == 0) [[likely]]
            {
                if (next_segment == 0)
                {
                    writer_generation ^= 1;
                    writer_position = 0;
                }
                else
                {
                    writer_position += 1;
                }
                writer_current_segment = next_segment;
                const uint64_t new_metadata = (static_cast<uint64_t>(writer_generation) << 32) | static_cast<uint64_t>(writer_current_segment);
                join_metadata.store(new_metadata, std::memory_order_release);
                writer_next_segment_boundary = segment_boundaries[next_segment];
            }
            else [[unlikely]]
            {
                return std::nullopt;
            }
        }
        Entry<T> *entry = &values[writer_position];
        ++writer_position;
        return std::make_optional<WriteGuard>(writer_generation, entry);
    }
};