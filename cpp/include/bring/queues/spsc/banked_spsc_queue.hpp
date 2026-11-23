#pragma once

#include "bring/detail/batch_fill.hpp"
#include "bring/detail/endpoint_access.hpp"
#include "bring/queues/queue_options.hpp"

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
#include <new>
#include <span>
#include <type_traits>
#include <utility>

namespace bring
{

namespace detail
{
template <typename T, std::size_t Capacity, QueueOptions Geometry, std::size_t PublicationBanks = std::min(8uz, Capacity / Geometry.publication_block),
          std::unsigned_integral Counter = std::size_t>
class BasicSpscQueue
{
  public:
    static constexpr std::size_t capacity = Capacity;
    static constexpr std::size_t cache_line_size = Geometry.cache_line_size;
    static constexpr std::size_t publication_block_size = Geometry.publication_block;
    static constexpr std::size_t publication_metadata_bytes = PublicationBanks * cache_line_size;
    static constexpr std::size_t payload_storage_bytes = Capacity * sizeof(T);

  private:
    static_assert(std::is_object_v<T> && !std::is_array_v<T> && std::same_as<T, std::remove_cv_t<T>>);
    static_assert(std::is_trivially_destructible_v<T>, "Payload destruction is not tracked");
    static_assert(std::has_single_bit(PublicationBanks) && PublicationBanks <= Capacity / publication_block_size);
    static_assert(cache_line_size >= alignof(std::atomic<Counter>));
    static_assert(!std::same_as<Counter, bool> && std::atomic<Counter>::is_always_lock_free);
    static_assert(Capacity <= std::numeric_limits<Counter>::max() / 2, "Distances must fit below half the counter range");
    static_assert(Capacity <= std::numeric_limits<std::size_t>::max() / sizeof(T));

    static constexpr std::size_t segment_size = Capacity / Geometry.reclamation_segments;

    struct alignas(cache_line_size) CounterLine
    {
        std::atomic<Counter> value{0};
    };
    static_assert(sizeof(CounterLine) == cache_line_size);

    struct State
    {
        std::array<CounterLine, PublicationBanks> published;
        CounterLine reclaimed;
        // Starting this byte array's lifetime implicitly creates a T[Capacity]
        // array in its storage (C++ [intro.object]). Construct elements before
        // publishing them. Publication blocks impose no physical layout.
        alignas(std::max(cache_line_size, alignof(T))) std::byte payload[Capacity * sizeof(T)];

        // User-provided constructor avoids value-initializing the payload bytes.
        State() noexcept {}

        void *storage(Counter pos) noexcept
        {
            const auto index = static_cast<std::size_t>(pos) & (Capacity - 1);
            return payload + index * sizeof(T);
        }

        T *values(Counter pos) noexcept
        {
            return std::launder(static_cast<T *>(storage(pos)));
        }

        void publish(Counter begin, std::size_t count) noexcept
        {
            const auto end = static_cast<Counter>(begin + count);
            // All batch payload is initialized before any publication. A
            // single store per distinct touched bank certifies the full
            // prefix and ages bank values even when a batch skips blocks.
            const auto blocks = ((begin & (publication_block_size - 1)) + count + publication_block_size - 1) / publication_block_size;
            const auto banks = std::min(blocks, PublicationBanks);
            const auto first = begin / publication_block_size;
            for (std::size_t i = 0; i < banks; ++i)
                published[(first + i) & (PublicationBanks - 1)].value.store(end, std::memory_order_release);
        }

        Counter acquire(Counter pos) noexcept
        {
            return published[(pos / publication_block_size) & (PublicationBanks - 1)].value.load(std::memory_order_acquire);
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
    BasicSpscQueue() = delete;

    class alignas(cache_line_size) Writer
    {
        friend class BasicSpscQueue;
        std::shared_ptr<State> owner_;
        Counter pos_ = 0;
        Counter limit_ = static_cast<Counter>(Capacity);
        [[no_unique_address]] EndpointAccess access_;

        explicit Writer(std::shared_ptr<State> owner) noexcept : owner_(std::move(owner)) {}

        bool prepare_write() noexcept
        {
            if (pos_ != limit_) [[likely]]
                return true;
            // The reader's release follows all payload reads in those segments.
            limit_ = static_cast<Counter>(owner_->reclaimed.value.load(std::memory_order_acquire) + Capacity);
            return pos_ != limit_;
        }

        std::size_t writable_batch(std::size_t requested) noexcept
        {
            if (requested == 0 || !prepare_write())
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
            EndpointAccess::Guard guard(access_);
            if (!prepare_write())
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
            EndpointAccess::Guard guard(access_);
            if (!prepare_write())
                return false;
            const auto begin = pos_;
            auto &state = *owner_;
            std::memcpy(state.storage(begin), std::addressof(value), sizeof(T));
            commit(state, begin, 1);
            return true;
        }

        // Accepts a contiguous prefix ending no later than the physical ring end.
        // Source storage must not overlap queue storage.
        [[nodiscard]] std::size_t write_batch(std::span<const T> values) noexcept
            requires(byte_copyable)
        {
            assert(owner_);
            EndpointAccess::Guard guard(access_);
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
            return produce_up_to(requested,
                                 [&](std::span<T> slots) noexcept
                                 {
                                     std::invoke(std::forward<F>(fill), std::span{slots});
                                     return slots.size();
                                 });
        }

        // The callback borrows contiguous writable slots and returns the initialized
        // prefix length. Zero or an out-of-range count publishes nothing.
        template <CountedBatchFill<T> F>
            requires std::is_trivially_default_constructible_v<T>
        [[nodiscard]] std::size_t produce_up_to(std::size_t requested, F &&fill) noexcept
        {
            assert(owner_);
            EndpointAccess::Guard guard(access_);
            const auto offered = writable_batch(requested);
            if (offered == 0)
                return 0;

            const auto begin = pos_;
            auto &state = *owner_;
            auto *storage = static_cast<std::byte *>(state.storage(begin));
            for (std::size_t i = 0; i < offered; ++i)
                ::new (static_cast<void *>(storage + i * sizeof(T))) T;
            const auto written = fill_prefix(std::span<T>{state.values(begin), offered}, std::forward<F>(fill));
            if (written != 0)
                commit(state, begin, written);
            return written;
        }
    };

    class alignas(cache_line_size) Reader
    {
        friend class BasicSpscQueue;
        std::shared_ptr<State> owner_;
        Counter pos_ = 0;
        Counter published_ = 0;
        Counter limit_ = 0;
        Counter segment_end_ = static_cast<Counter>(segment_size);
        [[no_unique_address]] EndpointAccess access_;

        explicit Reader(std::shared_ptr<State> owner) noexcept : owner_(std::move(owner)) {}

        void release_completed() noexcept
        {
            if (pos_ == segment_end_)
            {
                owner_->reclaimed.value.store(pos_, std::memory_order_release);
                segment_end_ = static_cast<Counter>(segment_end_ + segment_size);
            }
        }

        bool prepare_read() noexcept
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
            EndpointAccess::Guard guard(access_);
            if (!prepare_read())
                return false;
            const auto begin = pos_;
            const T &value = *owner_->values(begin);
            std::invoke(std::forward<F>(consume), value);
            pos_ = static_cast<Counter>(begin + 1);
            return true;
        }

        [[nodiscard]] bool try_read(T &value) noexcept
            requires(std::is_trivially_copyable_v<T>)
        {
            return try_consume([&value](const T &source) noexcept { std::memcpy(std::addressof(value), std::addressof(source), sizeof(T)); });
        }

        template <typename F>
            requires std::is_nothrow_invocable_v<F, std::span<const T>>
        [[nodiscard]] std::size_t consume_batch(std::size_t requested, F &&consume) noexcept
        {
            assert(owner_);
            EndpointAccess::Guard guard(access_);
            if (requested == 0 || !prepare_read())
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
            EndpointAccess::Guard guard(access_);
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

} // namespace detail

// One producer and one consumer, each confined to one thread at a time.
// Factory-only, move-only endpoints prevent creating duplicate participants.
// Operations never wait. References/spans passed to callbacks expire on return;
// callbacks must not reenter, move, or destroy their endpoint.
//
// Single-item reads release a completed segment on the next read operation
// (even an empty one), or explicitly by Reader::release(). Batch reads release
// all completed segments after their callback returns.
// See docs/queues/spsc/README.md for memory orders, layout, and banked publication.
template <typename T, std::size_t Capacity, QueueOptions Options = {}>
using BankedSpscQueue = detail::BasicSpscQueue<T, Capacity, detail::resolve_queue_options<Capacity, Options, 64>()>;

} // namespace bring
