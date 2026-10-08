#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <concepts>
#include <cstddef>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>

namespace bring
{

namespace detail
{
// Callback borrows must not overlap another operation on the same endpoint.
// These checks, including their state, disappear in release builds.
class SpscAccess
{
#ifndef NDEBUG
    bool active_ = false;
#endif

  public:
    SpscAccess() = default;
    SpscAccess(const SpscAccess &) = delete;
    SpscAccess &operator=(const SpscAccess &) = delete;

    SpscAccess(SpscAccess &&other) noexcept
    {
        (void)other;
        assert(!other.active_);
    }
    SpscAccess &operator=(SpscAccess &&other) noexcept
    {
        (void)other;
        assert(!active_ && !other.active_);
        return *this;
    }
    ~SpscAccess()
    {
        assert(!active_);
    }

    class Guard
    {
#ifndef NDEBUG
        SpscAccess &access_;
#endif
      public:
        explicit Guard(SpscAccess &access) noexcept
#ifndef NDEBUG
            : access_(access)
#endif
        {
            (void)access;
            assert(!access.active_);
#ifndef NDEBUG
            access.active_ = true;
#endif
        }
        Guard(const Guard &) = delete;
        Guard &operator=(const Guard &) = delete;
        ~Guard()
        {
#ifndef NDEBUG
            access_.active_ = false;
#endif
        }
    };
};
} // namespace detail

// One producer and one consumer, each confined to one thread at a time.
// Factory-only, move-only endpoints prevent creating duplicate participants.
// Operations never wait. References/spans passed to callbacks expire on return;
// callbacks must not reenter, move, or destroy their endpoint.
//
// Single-item reads release a completed segment on the next read operation
// (even an empty one), or explicitly by Reader::release(). Batch reads release
// all completed segments after their callback returns.
// See docs/spsc_queue.md for memory orders, layout, and banked publication.
template <typename T, std::size_t Capacity, std::size_t ReaderSegments = 4, std::size_t PublicationBlock = std::min<std::size_t>(64, Capacity / ReaderSegments),
          std::size_t PublicationBanks = std::min<std::size_t>(8, Capacity / PublicationBlock), std::size_t CacheLine = 64, std::unsigned_integral Counter = std::size_t>
class SpscQueue
{
    static_assert(std::is_object_v<T> && !std::is_array_v<T> && std::same_as<T, std::remove_cv_t<T>>);
    static_assert(std::is_trivially_destructible_v<T>, "Payload destruction is not tracked");
    static_assert(std::has_single_bit(Capacity));
    static_assert(std::has_single_bit(ReaderSegments) && ReaderSegments >= 2 && ReaderSegments <= Capacity);
    static_assert(std::has_single_bit(PublicationBlock) && PublicationBlock <= Capacity / ReaderSegments);
    static_assert(std::has_single_bit(PublicationBanks) && PublicationBanks <= Capacity / PublicationBlock);
    static_assert(std::has_single_bit(CacheLine) && CacheLine >= alignof(std::atomic<Counter>));
    static_assert(!std::same_as<Counter, bool> && std::atomic<Counter>::is_always_lock_free);
    static_assert(Capacity <= std::numeric_limits<Counter>::max() / 2, "Distances must fit below half the counter range");
    static_assert(Capacity <= std::numeric_limits<std::size_t>::max() / sizeof(T));

    static constexpr std::size_t segment_size = Capacity / ReaderSegments;

    struct alignas(CacheLine) CounterLine
    {
        std::atomic<Counter> value{0};
    };
    static_assert(sizeof(CounterLine) == CacheLine);

    struct State
    {
        std::array<CounterLine, PublicationBanks> published;
        CounterLine reclaimed;
        // Starting this byte array's lifetime implicitly creates a T[Capacity]
        // array in its storage (C++ [intro.object]). Construct elements before
        // publishing them. Publication blocks impose no physical layout.
        alignas(std::max(CacheLine, alignof(T))) std::byte payload[Capacity * sizeof(T)];

        // User-provided constructor avoids value-initializing the payload bytes.
        State() noexcept {}

        void *storage(Counter pos) noexcept
        {
            const auto index = static_cast<std::size_t>(pos) & (Capacity - 1);
            return payload + index * sizeof(T);
        }

        const T *values(Counter pos) noexcept
        {
            return std::launder(static_cast<const T *>(storage(pos)));
        }

        void publish(Counter begin, std::size_t count) noexcept
        {
            const auto end = static_cast<Counter>(begin + count);
            // All batch payload is initialized before any publication. A
            // single store per distinct touched bank certifies the full
            // prefix and ages bank values even when a batch skips blocks.
            const auto blocks = ((begin & (PublicationBlock - 1)) + count + PublicationBlock - 1) / PublicationBlock;
            const auto banks = std::min(blocks, PublicationBanks);
            const auto first = begin / PublicationBlock;
            for (std::size_t i = 0; i < banks; ++i)
                published[(first + i) & (PublicationBanks - 1)].value.store(end, std::memory_order_release);
        }

        Counter acquire(Counter pos) noexcept
        {
            return published[(pos / PublicationBlock) & (PublicationBanks - 1)].value.load(std::memory_order_acquire);
        }
    };

    // Explicit unsigned reduction also handles small Counter types, whose
    // subtraction otherwise promotes to int. Small counters are useful in tests.
    static constexpr std::size_t distance(Counter end, Counter begin) noexcept
    {
        return static_cast<Counter>(end - begin);
    }
    static constexpr bool available(Counter end, Counter begin) noexcept
    {
        const auto count = distance(end, begin);
        return count != 0 && count <= Capacity;
    }

    // A trivial copy constructor also guarantees that member lifetimes can be
    // started by copying; trivially-copyable alone includes assignment-only types.
    static constexpr bool byte_copyable = std::is_trivially_copyable_v<T> && std::is_trivially_copy_constructible_v<T>;

  public:
    static constexpr std::size_t capacity = Capacity;
    static constexpr std::size_t cache_line_size = CacheLine;
    static constexpr std::size_t publication_block_size = PublicationBlock;
    static constexpr std::size_t publication_metadata_bytes = PublicationBanks * CacheLine;
    static constexpr std::size_t payload_storage_bytes = Capacity * sizeof(T);

    SpscQueue() = delete;

    class alignas(CacheLine) Writer
    {
        friend class SpscQueue;
        std::shared_ptr<State> owner_;
        Counter pos_ = 0;
        Counter limit_ = static_cast<Counter>(Capacity);
        [[no_unique_address]] detail::SpscAccess access_;

        explicit Writer(std::shared_ptr<State> owner) noexcept : owner_(std::move(owner)) {}

        bool writable() noexcept
        {
            if (pos_ != limit_) [[likely]]
                return true;
            // The reader's release follows all payload reads in those segments.
            limit_ = static_cast<Counter>(owner_->reclaimed.value.load(std::memory_order_acquire) + Capacity);
            return pos_ != limit_;
        }

        std::size_t writable_batch(std::size_t requested) noexcept
        {
            if (requested == 0 || !writable())
                return 0;
            return std::min({requested, distance(limit_, pos_), Capacity - (pos_ & (Capacity - 1))});
        }

        void commit(State &state, Counter begin, std::size_t count) noexcept
        {
            const auto end = static_cast<Counter>(begin + count);
            pos_ = end;
            state.publish(begin, count);
        }

      public:
        Writer(const Writer &) = delete;
        Writer &operator=(const Writer &) = delete;
        Writer(Writer &&) noexcept = default;
        Writer &operator=(Writer &&) noexcept = default;

        template <typename... Args>
            requires std::is_nothrow_constructible_v<T, Args...>
        [[nodiscard]] bool try_emplace(Args &&...args) noexcept
        {
            assert(owner_);
            detail::SpscAccess::Guard guard(access_);
            if (!writable())
                return false;
            const auto begin = pos_;
            auto &state = *owner_;
            std::construct_at(static_cast<T *>(state.storage(begin)), std::forward<Args>(args)...);
            commit(state, begin, 1);
            return true;
        }

        [[nodiscard]] bool try_write(const T &value) noexcept
            requires(byte_copyable)
        {
            assert(owner_);
            detail::SpscAccess::Guard guard(access_);
            if (!writable())
                return false;
            const auto begin = pos_;
            auto &state = *owner_;
            std::memcpy(state.storage(begin), &value, sizeof(T));
            commit(state, begin, 1);
            return true;
        }

        // Accepts a contiguous prefix ending no later than the physical ring end.
        // Source storage must not overlap queue storage.
        [[nodiscard]] std::size_t write_batch(std::span<const T> values) noexcept
            requires(byte_copyable)
        {
            assert(owner_);
            detail::SpscAccess::Guard guard(access_);
            const auto count = writable_batch(values.size());
            if (count != 0)
            {
                const auto begin = pos_;
                auto &state = *owner_;
                std::memcpy(state.storage(begin), values.data(), count * sizeof(T));
                commit(state, begin, count);
            }
            return count;
        }

        // In-place batch construction: the callback initializes every provided
        // element. Default-initialization starts lifetimes without zero-filling.
        template <typename F>
            requires(std::is_trivially_default_constructible_v<T> && std::is_nothrow_invocable_v<F, std::span<T>>)
        [[nodiscard]] std::size_t produce_batch(std::size_t requested, F &&fill) noexcept
        {
            assert(owner_);
            detail::SpscAccess::Guard guard(access_);
            const auto count = writable_batch(requested);
            if (count != 0)
            {
                const auto begin = pos_;
                auto &state = *owner_;
                auto *storage = static_cast<std::byte *>(state.storage(begin));
                for (std::size_t i = 0; i < count; ++i)
                    ::new (static_cast<void *>(storage + i * sizeof(T))) T;
                auto *values = const_cast<T *>(state.values(begin));
                std::invoke(std::forward<F>(fill), std::span<T>{values, count});
                commit(state, begin, count);
            }
            return count;
        }
    };

    class alignas(CacheLine) Reader
    {
        friend class SpscQueue;
        std::shared_ptr<State> owner_;
        Counter pos_ = 0;
        Counter published_ = 0;
        Counter limit_ = 0;
        Counter segment_end_ = static_cast<Counter>(segment_size);
        [[no_unique_address]] detail::SpscAccess access_;

        explicit Reader(std::shared_ptr<State> owner) noexcept : owner_(std::move(owner)) {}

        void release_completed() noexcept
        {
            if (pos_ == segment_end_)
            {
                owner_->reclaimed.value.store(pos_, std::memory_order_release);
                segment_end_ = static_cast<Counter>(segment_end_ + segment_size);
            }
        }

        bool readable() noexcept
        {
            if (pos_ != limit_) [[likely]]
                return true;
            release_completed();
            if (pos_ == published_)
            {
                const auto observed = owner_->acquire(pos_);
                // A bank can still contain an earlier block's publication.
                if (!available(observed, pos_))
                    return false;
                published_ = observed;
            }
            // One hot-path check covers both publication and reclamation bounds.
            // Keep the farther acquired frontier across segment transitions.
            limit_ = static_cast<Counter>(pos_ + std::min(distance(published_, pos_), distance(segment_end_, pos_)));
            return true;
        }

      public:
        Reader(const Reader &) = delete;
        Reader &operator=(const Reader &) = delete;
        Reader(Reader &&) noexcept = default;
        Reader &operator=(Reader &&) noexcept = default;

        template <typename F>
            requires std::is_nothrow_invocable_v<F, const T &>
        [[nodiscard]] bool try_consume(F &&consume) noexcept
        {
            assert(owner_);
            detail::SpscAccess::Guard guard(access_);
            if (!readable())
                return false;
            const auto begin = pos_;
            std::invoke(std::forward<F>(consume), *owner_->values(begin));
            pos_ = static_cast<Counter>(begin + 1);
            return true;
        }

        [[nodiscard]] bool try_read(T &value) noexcept
            requires(std::is_trivially_copyable_v<T>)
        {
            return try_consume([&value](const T &source) noexcept { std::memcpy(&value, &source, sizeof(T)); });
        }

        template <typename F>
            requires std::is_nothrow_invocable_v<F, std::span<const T>>
        [[nodiscard]] std::size_t consume_batch(std::size_t requested, F &&consume) noexcept
        {
            assert(owner_);
            detail::SpscAccess::Guard guard(access_);
            if (requested == 0 || !readable())
                return 0;
            const auto count = std::min({requested, distance(published_, pos_), Capacity - (pos_ & (Capacity - 1))});
            const auto begin = pos_;
            std::invoke(std::forward<F>(consume), std::span<const T>{owner_->values(begin), count});
            pos_ = static_cast<Counter>(begin + count);
            if (count >= distance(segment_end_, begin))
            {
                // Release every completed segment only after the borrow ends.
                const auto completed = static_cast<Counter>(pos_ & ~(segment_size - 1));
                owner_->reclaimed.value.store(completed, std::memory_order_release);
                segment_end_ = static_cast<Counter>(completed + segment_size);
            }
            limit_ = static_cast<Counter>(pos_ + std::min(distance(published_, pos_), distance(segment_end_, pos_)));
            return count;
        }

        // Useful when the caller stops consuming exactly at a segment boundary.
        // Does not release unread items or a partly consumed segment.
        void release() noexcept
        {
            assert(owner_);
            detail::SpscAccess::Guard guard(access_);
            release_completed();
        }
    };

    struct Endpoints
    {
        Writer writer;
        Reader reader;
    };

    [[nodiscard]] static Endpoints create()
    {
        auto state = std::make_shared<State>();
        return {Writer{state}, Reader{std::move(state)}};
    }
};

} // namespace bring
