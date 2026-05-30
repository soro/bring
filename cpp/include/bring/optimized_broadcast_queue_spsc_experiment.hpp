#pragma once

#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstring>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

#ifndef BRING_CACHE_LINE_SIZE
#if defined(__cpp_lib_hardware_interference_size) && __cpp_lib_hardware_interference_size >= 201703L
#define BRING_CACHE_LINE_SIZE std::hardware_destructive_interference_size
#else
#define BRING_CACHE_LINE_SIZE 64
#endif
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
#define BRING_CPU_PAUSE() __asm__ __volatile__("pause" ::: "memory")
#elif (defined(__GNUC__) || defined(__clang__)) && (defined(__aarch64__) || defined(__arm__))
#define BRING_CPU_PAUSE() __asm__ __volatile__("yield" ::: "memory")
#elif defined(_MSC_VER)
#include <intrin.h>
#define BRING_CPU_PAUSE()                                                                                                                                                                              \
    do                                                                                                                                                                                                 \
    {                                                                                                                                                                                                  \
        _ReadWriteBarrier();                                                                                                                                                                           \
        _mm_pause();                                                                                                                                                                                   \
        _ReadWriteBarrier();                                                                                                                                                                           \
    } while (false)
#else
#define BRING_CPU_PAUSE() std::atomic_signal_fence(std::memory_order_seq_cst)
#endif
#endif

struct alignas(BRING_CACHE_LINE_SIZE) SpscExperimentReaderCounts
{
    std::atomic<size_t> reader_count;
};

template <typename T, size_t Size, size_t NumReaderSegments = 4> struct BroadcastQueueSpscExperiment : std::enable_shared_from_this<BroadcastQueueSpscExperiment<T, Size, NumReaderSegments>>
{
    static_assert(std::has_single_bit(Size), "Size must be power of 2");
    static_assert(std::has_single_bit(NumReaderSegments), "Reader segment count must be power of 2");
    static_assert(Size >= NumReaderSegments, "Size must provide at least one slot per reader segment");
    static_assert(std::is_trivially_destructible_v<T>, "BroadcastQueueSpscExperiment currently requires trivially destructible payloads");

  private:
    static constexpr size_t MASK = Size - 1;

    static constexpr size_t READER_SEGMENT_SIZE = Size / NumReaderSegments;
    static constexpr size_t READER_SEGMENT_MASK = NumReaderSegments - 1;
    static constexpr size_t READER_SEGMENT_SHIFT = std::countr_zero(READER_SEGMENT_SIZE);

    struct alignas(alignof(T)) Slot
    {
        std::byte storage[sizeof(T)];
    };

    std::array<Slot, Size> buffer_;
    std::array<SpscExperimentReaderCounts, NumReaderSegments> reader_counts_;

    alignas(BRING_CACHE_LINE_SIZE) std::atomic<size_t> write_pos_;

    struct alignas(BRING_CACHE_LINE_SIZE) WriterState
    {
        size_t pos;
        size_t reader_segment_limit;
        size_t reader_segment_idx;
    } writer_;

    BRING_FORCE_INLINE void *slot_storage(size_t pos) noexcept
    {
        return buffer_[pos & MASK].storage;
    }

    BRING_FORCE_INLINE T *slot(size_t pos) noexcept
    {
        return reinterpret_cast<T *>(slot_storage(pos));
    }

    BroadcastQueueSpscExperiment() noexcept
    {
        for (auto &count : reader_counts_)
        {
            count.reader_count.store(0, std::memory_order_relaxed);
        }
        reader_counts_[0].reader_count.store(1, std::memory_order_relaxed);

        write_pos_.store(0, std::memory_order_release);
        writer_ = {0, READER_SEGMENT_SIZE, 0};
    }

    BRING_FORCE_INLINE std::shared_ptr<BroadcastQueueSpscExperiment> shared_owner() noexcept
    {
        auto owner = this->weak_from_this().lock();
        assert(owner && "BroadcastQueueSpscExperiment instances must be created with BroadcastQueueSpscExperiment::create_queue()");
        return owner;
    }

  public:
    ~BroadcastQueueSpscExperiment() = default;

    BroadcastQueueSpscExperiment(const BroadcastQueueSpscExperiment &) = delete;
    BroadcastQueueSpscExperiment &operator=(const BroadcastQueueSpscExperiment &) = delete;
    BroadcastQueueSpscExperiment(BroadcastQueueSpscExperiment &&) = delete;
    BroadcastQueueSpscExperiment &operator=(BroadcastQueueSpscExperiment &&) = delete;

    class Writer
    {
        std::shared_ptr<BroadcastQueueSpscExperiment> q_owner_;
        BroadcastQueueSpscExperiment *q_;

        explicit Writer(std::shared_ptr<BroadcastQueueSpscExperiment> q) noexcept : q_owner_(std::move(q)), q_(q_owner_.get())
        {
            assert(q_);
        }

        friend struct BroadcastQueueSpscExperiment;

        BRING_FORCE_INLINE void commit_write(size_t commit_pos) noexcept
        {
            q_->writer_.pos = commit_pos;
            q_->write_pos_.store(commit_pos, std::memory_order_release);
        }

      public:
        ~Writer() = default;

        Writer(const Writer &) = delete;
        Writer &operator=(const Writer &) = delete;
        Writer(Writer &&) = delete;
        Writer &operator=(Writer &&) = delete;

        template <typename... Args>
            requires std::is_nothrow_constructible_v<T, Args...>
        BRING_FORCE_INLINE bool try_emplace(Args &&...args) noexcept
        {
            void *storage = nullptr;
            size_t commit_pos = 0;
            if (!reserve_write(storage, commit_pos))
            {
                return false;
            }

            std::construct_at(reinterpret_cast<T *>(storage), std::forward<Args>(args)...);
            commit_write(commit_pos);
            return true;
        }

        BRING_FORCE_INLINE bool try_write(const T &value) noexcept
            requires std::is_trivially_copyable_v<T>
        {
            void *storage = nullptr;
            size_t commit_pos = 0;
            if (!reserve_write(storage, commit_pos))
            {
                return false;
            }

            std::memcpy(std::start_lifetime_as<T>(storage), &value, sizeof(T));
            commit_write(commit_pos);
            return true;
        }

      private:
        BRING_FORCE_INLINE bool reserve_write(void *&storage, size_t &commit_pos) noexcept
        {
            if (q_->writer_.pos == q_->writer_.reader_segment_limit) [[unlikely]]
            {
                if (!handle_writer_transition())
                {
                    return false;
                }
            }

            commit_pos = q_->writer_.pos + 1;
            storage = q_->slot_storage(q_->writer_.pos);
            return true;
        }

        BRING_NO_INLINE bool handle_writer_transition() noexcept
        {
            const size_t next_idx = (q_->writer_.reader_segment_idx + 1) & READER_SEGMENT_MASK;

            if (q_->reader_counts_[next_idx].reader_count.load(std::memory_order_acquire) != 0)
            {
                BRING_CPU_PAUSE();
                return false;
            }

            q_->writer_.reader_segment_idx = next_idx;
            q_->writer_.reader_segment_limit += READER_SEGMENT_SIZE;
            return true;
        }
    };

    class Subscriber
    {
        friend struct BroadcastQueueSpscExperiment;

        std::shared_ptr<BroadcastQueueSpscExperiment> q_owner_;
        BroadcastQueueSpscExperiment *q_ = nullptr;

        size_t r_pos_ = 0;
        size_t r_cached_limit_ = 0;

        size_t r_reader_segment_boundary_ = 0;
        size_t r_reader_segment_idx_ = 0;

        Subscriber(std::shared_ptr<BroadcastQueueSpscExperiment> q, size_t pos, size_t reader_segment_idx) noexcept
            : q_owner_(std::move(q)), q_(q_owner_.get()), r_pos_(pos), r_cached_limit_(0), r_reader_segment_idx_(reader_segment_idx)
        {
            assert(q_);
            const size_t segment_base = (r_pos_ >> READER_SEGMENT_SHIFT) << READER_SEGMENT_SHIFT;
            r_reader_segment_boundary_ = segment_base + READER_SEGMENT_SIZE;
        }

        BRING_NO_INLINE void handle_reader_segment_transition() noexcept
        {
            const size_t prev = r_reader_segment_idx_;
            const size_t next = (prev + 1) & READER_SEGMENT_MASK;

            q_->reader_counts_[next].reader_count.fetch_add(1, std::memory_order_relaxed);
            q_->reader_counts_[prev].reader_count.fetch_sub(1, std::memory_order_release);

            r_reader_segment_idx_ = next;
            r_reader_segment_boundary_ += READER_SEGMENT_SIZE;
        }

      public:
        Subscriber() = default;

        ~Subscriber() noexcept
        {
            if (q_)
            {
                q_->reader_counts_[r_reader_segment_idx_].reader_count.fetch_sub(1, std::memory_order_release);
            }
        }

        Subscriber(Subscriber &&other) noexcept
            : q_owner_(std::move(other.q_owner_)), q_(other.q_), r_pos_(other.r_pos_), r_cached_limit_(other.r_cached_limit_), r_reader_segment_boundary_(other.r_reader_segment_boundary_),
              r_reader_segment_idx_(other.r_reader_segment_idx_)
        {
            other.q_ = nullptr;
        }

        Subscriber &operator=(Subscriber &&other) noexcept
        {
            if (this != &other)
            {
                if (q_)
                {
                    q_->reader_counts_[r_reader_segment_idx_].reader_count.fetch_sub(1, std::memory_order_release);
                }

                q_owner_ = std::move(other.q_owner_);
                q_ = other.q_;
                r_pos_ = other.r_pos_;
                r_cached_limit_ = other.r_cached_limit_;
                r_reader_segment_boundary_ = other.r_reader_segment_boundary_;
                r_reader_segment_idx_ = other.r_reader_segment_idx_;

                other.q_ = nullptr;
            }
            return *this;
        }

        Subscriber(const Subscriber &) = delete;
        Subscriber &operator=(const Subscriber &) = delete;

        // Returns a transient view into the ring buffer. The pointed-to value must
        // be consumed or copied before this subscriber advances far enough for the
        // writer to reuse the slot; retaining it is outside this low-level API's
        // safety contract.
        BRING_FORCE_INLINE T *poll() noexcept
        {
            if (!q_)
            {
                return nullptr;
            }

            if (r_pos_ >= r_cached_limit_) [[unlikely]]
            {
                const size_t write_limit = q_->write_pos_.load(std::memory_order_acquire);
                if (write_limit > r_pos_)
                {
                    r_cached_limit_ = write_limit;
                }
                else
                {
                    return nullptr;
                }
            }

            if (r_pos_ == r_reader_segment_boundary_) [[unlikely]]
            {
                handle_reader_segment_transition();
            }

            T *value = q_->slot(r_pos_);
            ++r_pos_;
            return value;
        }
    };

    using Reader = Subscriber;

    struct Instance
    {
        std::shared_ptr<BroadcastQueueSpscExperiment> queue;
        std::unique_ptr<Writer> writer;
    };

    struct Endpoints
    {
        std::shared_ptr<BroadcastQueueSpscExperiment> queue;
        std::unique_ptr<Writer> writer;
        std::unique_ptr<Reader> reader;
    };

    [[nodiscard]] static std::shared_ptr<BroadcastQueueSpscExperiment> create_queue()
    {
        return std::shared_ptr<BroadcastQueueSpscExperiment>(new BroadcastQueueSpscExperiment());
    }

    // Flexible writer-first construction. The synthetic reader preserves writes
    // until get_reader() is called; if the writer reaches capacity first,
    // try_write()/try_emplace() return false until the reader advances.
    [[nodiscard]] static Instance create()
    {
        auto queue = create_queue();
        auto writer = queue->get_writer();
        return {std::move(queue), std::move(writer)};
    }

    // Safe SPSC construction: returns the only writer and the only reader.
    [[nodiscard]] static Endpoints create_endpoints()
    {
        auto queue = create_queue();
        auto writer = queue->get_writer();
        auto reader = queue->get_reader();
        return {std::move(queue), std::move(writer), std::move(reader)};
    }

    // Unsafe endpoint accessors. Each accessor must be called at most once for a
    // queue, and the returned endpoints must be used as SPSC endpoints. The
    // reader adopts the synthetic reader count installed at construction, so
    // writes completed before the reader is obtained remain visible until the
    // writer fills the ring.
    [[nodiscard]] std::unique_ptr<Writer> get_writer()
    {
        return std::unique_ptr<Writer>(new Writer(shared_owner()));
    }

    [[nodiscard]] std::unique_ptr<Reader> get_reader()
    {
        return std::unique_ptr<Reader>(new Reader(shared_owner(), 0, 0));
    }

    [[nodiscard]] Subscriber subscribe() noexcept
    {
        return Subscriber(shared_owner(), 0, 0);
    }
};
