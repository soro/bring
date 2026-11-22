#pragma once

#include "bring/queues/mpmc/detail/masked_mpmc_storage.hpp"
#include "bring/detail/endpoint_access.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>

namespace bring
{

// Bounded FIFO work queue with one thread per move-only endpoint. Transfer idle
// endpoints between threads with external synchronization. Constructors and
// callbacks must not reenter, move or destroy their endpoint. A consumer borrows
// its slot only until its callback returns.
// Each epoch contains whole ring laps. Zero selects the maximum representable
// interval. At the boundary try operations may return unavailable while
// consumers finish the last lap and an endpoint rotates the claim cursors.
template <class T, std::size_t Capacity, std::size_t Producers, std::size_t Consumers, std::size_t BlockSize = std::min(32uz, Capacity), std::uint64_t EpochLaps = 0> class RotatingMaskedMpmcQueue
{
    using Storage = detail::MaskedMpmcStorage<T, Capacity, Producers, Consumers, BlockSize>;
    using Ticket = typename Storage::Ticket;
    using CursorPair = typename Storage::CursorPair;
    using CompletionRow = typename Storage::CompletionRow;
    static_assert(EpochLaps <= Storage::ticket_limit / Capacity, "Epoch does not fit in the lap tag or ticket counter");

  public:
    static constexpr std::size_t capacity = Capacity;
    static constexpr std::size_t block_size = BlockSize;
    static constexpr Ticket epoch_ticket_limit = EpochLaps == 0 ? Storage::ticket_limit : EpochLaps * Capacity;

    enum class Result
    {
        success,
        unavailable
    };

  private:
    static constexpr std::size_t endpoint_count = Producers + Consumers;

    struct State : Storage
    {
        std::array<CursorPair, endpoint_count + 1> pairs;
        std::mutex rotation_mutex;
        std::size_t active_pair_index = 0;
        // Each endpoint keeps its binding even when idle or abandoned. The
        // rotation mutex protects the per-pair counts and the active index.
        std::array<std::size_t, endpoint_count + 1> binding_counts{endpoint_count};

#if __has_cpp_attribute(gnu::cold)
        [[gnu::cold]]
#endif
        bool try_advance_epoch(CursorPair *&bound_pair) noexcept
        {
            std::unique_lock lock(rotation_mutex, std::try_to_lock);
            if (!lock.owns_lock())
                return false;

            auto &current = pairs[active_pair_index];
            if (bound_pair == &current)
            {
                // The final reader can have claimed a ticket but still be using
                // its payload. Acquire every final-lap completion before reuse.
                if (current.read.next.load(std::memory_order_relaxed) != epoch_ticket_limit || !this->final_lap_retired(epoch_ticket_limit))
                    return false;

                const auto free = std::find(binding_counts.begin(), binding_counts.end(), 0uz);
                assert(free != binding_counts.end()); // N registrations and N+1 pairs.
                const auto next_pair_index = static_cast<std::size_t>(free - binding_counts.begin());
                pairs[next_pair_index].reset();
                // Late scans on a pinned old pair may still load the mask words;
                // their CAS against the saturated cursor must fail.
                this->clear_rows();
                active_pair_index = next_pair_index;
            }

            auto &old_count = binding_counts[static_cast<std::size_t>(bound_pair - pairs.data())];
            assert(old_count > 0);
            --old_count;
            ++binding_counts[active_pair_index];
            bound_pair = &pairs[active_pair_index];
            return true;
        }
    };

    template <bool Writing> class alignas(Storage::cache_line_size) Endpoint
    {
        friend class RotatingMaskedMpmcQueue;
        std::shared_ptr<State> owner_;
        CursorPair *cursors_;
        CompletionRow *row_;
        typename Storage::LocalProgress progress_;
        [[no_unique_address]] detail::EndpointAccess access_;

        Endpoint(const std::shared_ptr<State> &state, CompletionRow &row) noexcept : owner_(state), cursors_(&state->pairs[0]), row_(&row) {}

        bool claim(Ticket &ticket) noexcept
        {
            const auto result = progress_.template claim<Writing, epoch_ticket_limit>(*owner_, *cursors_, *row_, ticket);
            if (result == detail::MaskedMpmcResult::exhausted) [[unlikely]]
            {
                if (owner_->try_advance_epoch(cursors_))
                    progress_ = {};
            }
            return result == detail::MaskedMpmcResult::success;
        }

      public:
        Endpoint(Endpoint &&) noexcept = default;
        Endpoint &operator=(Endpoint &&) noexcept = default;

        template <class... Args>
            requires(Writing && std::is_nothrow_constructible_v<T, Args...>)
        [[nodiscard]] Result try_emplace(Args &&...args) noexcept
        {
            assert(owner_);
            detail::EndpointAccess::Guard guard(access_);
            Ticket ticket;
            if (!claim(ticket))
                return Result::unavailable;
            std::construct_at(std::addressof(owner_->payload[Storage::slot_index(ticket)].value), std::forward<Args>(args)...);
            progress_.mark_complete(ticket);
            return Result::success;
        }

        [[nodiscard]] Result try_write(const T &value) noexcept
            requires(Writing && std::is_nothrow_copy_constructible_v<T>)
        {
            return try_emplace(value);
        }

        template <class F>
            requires(!Writing && std::is_nothrow_invocable_v<F, const T &>)
        [[nodiscard]] Result try_consume(F &&consume) noexcept
        {
            assert(owner_);
            detail::EndpointAccess::Guard guard(access_);
            Ticket ticket;
            if (!claim(ticket))
                return Result::unavailable;
            const T &value = owner_->payload[Storage::slot_index(ticket)].value;
            std::invoke(std::forward<F>(consume), value);
            progress_.mark_complete(ticket);
            return Result::success;
        }

        [[nodiscard]] Result try_read(T &value) noexcept
            requires(!Writing && std::is_nothrow_copy_assignable_v<T>)
        {
            return try_consume([&value](const T &item) noexcept { value = item; });
        }
    };

  public:
    using Writer = Endpoint<true>;
    using Reader = Endpoint<false>;

    struct Endpoints
    {
        std::array<Writer, Producers> writers;
        std::array<Reader, Consumers> readers;
    };

  private:
    template <std::size_t... W, std::size_t... R> static Endpoints make_endpoints(const std::shared_ptr<State> &state, std::index_sequence<W...>, std::index_sequence<R...>)
    {
        return {{Writer(state, state->ready_rows[W])...}, {Reader(state, state->released_rows[R])...}};
    }

  public:
    [[nodiscard]] static Endpoints create()
    {
        return make_endpoints(std::make_shared_for_overwrite<State>(), std::make_index_sequence<Producers>{}, std::make_index_sequence<Consumers>{});
    }

    RotatingMaskedMpmcQueue() = delete;
};
} // namespace bring
