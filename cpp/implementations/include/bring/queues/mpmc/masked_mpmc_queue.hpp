#pragma once

#include "bring/queues/mpmc/detail/masked_mpmc_storage.hpp"
#include "bring/detail/endpoint_access.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <functional>
#include <memory>
#include <type_traits>
#include <utility>

namespace bring
{

// Bounded work queue. Consumers claim in FIFO order and may finish in a
// different order. A stalled owner can hold up the head or reuse of its slot.
// An unavailable result permits retry after a lost claim or an unfinished slot.
//
// Confine each endpoint to one thread at a time and synchronize handoff between
// threads. A moved-from endpoint may be assigned or destroyed. Constructors and
// callbacks must not reenter, move, or destroy that endpoint. A consumer borrows
// its item only during its callback.
//
// Each side can claim ticket_limit items between quiescent resets. For example,
// with 32 slots and 32 slots/block, the limit is 137,438,953,440 items.
template <typename T, std::size_t Capacity, std::size_t Producers, std::size_t Consumers, std::size_t BlockSize = std::min(32uz, Capacity)> class MaskedMpmcQueue
{
  public:
    enum class Result
    {
        success,
        unavailable,
        exhausted
    };

  private:
    using Storage = detail::MaskedMpmcStorage<T, Capacity, Producers, Consumers, BlockSize, Result>;
    using Ticket = typename Storage::Ticket;

    struct State
    {
        typename Storage::CursorPair cursors;
        Storage storage;
    };

  public:
    static constexpr std::size_t capacity = Capacity;
    static constexpr std::size_t block_size = BlockSize;
    static constexpr Ticket ticket_limit = Storage::ticket_limit;

    struct Endpoints;

    class alignas(Storage::cache_line_size) Writer
    {
        friend class MaskedMpmcQueue;
        friend struct Endpoints;
        std::shared_ptr<State> owner_;
        typename Storage::CompletionRow *row_;
        typename Storage::LocalProgress progress_;
        [[no_unique_address]] detail::EndpointAccess access_;
        Writer(const std::shared_ptr<State> &state, std::size_t id) noexcept : owner_(state), row_(&state->storage.ready_rows[id]) {}

      public:
        Writer(Writer &&) noexcept = default;
        Writer &operator=(Writer &&) noexcept = default;

        template <typename... Args>
            requires std::is_nothrow_constructible_v<T, Args...>
        [[nodiscard]] Result try_emplace(Args &&...args) noexcept
        {
            assert(owner_);
            detail::EndpointAccess::Guard guard(access_);
            Ticket ticket;
            const auto result = progress_.template claim<true>(owner_->storage, owner_->cursors, *row_, ticket);
            if (result == Result::success)
            {
                std::construct_at(std::addressof(owner_->storage.payload[Storage::slot_index(ticket)].value), std::forward<Args>(args)...);
                progress_.mark_complete(ticket);
            }
            return result;
        }

        [[nodiscard]] Result try_write(const T &value) noexcept
            requires std::is_nothrow_copy_constructible_v<T>
        {
            return try_emplace(value);
        }
    };

    class alignas(Storage::cache_line_size) Reader
    {
        friend class MaskedMpmcQueue;
        friend struct Endpoints;
        std::shared_ptr<State> owner_;
        typename Storage::CompletionRow *row_;
        typename Storage::LocalProgress progress_;
        [[no_unique_address]] detail::EndpointAccess access_;
        Reader(const std::shared_ptr<State> &state, std::size_t id) noexcept : owner_(state), row_(&state->storage.released_rows[id]) {}

      public:
        Reader(Reader &&) noexcept = default;
        Reader &operator=(Reader &&) noexcept = default;

        template <typename F>
            requires std::is_nothrow_invocable_v<F, const T &>
        [[nodiscard]] Result try_consume(F &&consume) noexcept
        {
            assert(owner_);
            detail::EndpointAccess::Guard guard(access_);
            Ticket ticket;
            const auto result = progress_.template claim<false>(owner_->storage, owner_->cursors, *row_, ticket);
            if (result == Result::success)
            {
                const T &value = owner_->storage.payload[Storage::slot_index(ticket)].value;
                std::invoke(std::forward<F>(consume), value);
                progress_.mark_complete(ticket);
            }
            return result;
        }

        [[nodiscard]] Result try_read(T &value) noexcept
            requires std::is_nothrow_copy_assignable_v<T>
        {
            return try_consume([&value](const T &source) noexcept { value = source; });
        }
    };

    struct Endpoints
    {
        std::array<Writer, Producers> writers;
        std::array<Reader, Consumers> readers;

        // All operations and callbacks must have returned. The caller must
        // synchronize with all endpoint owners before resetting and before
        // resuming use. A nonempty queue or an incomplete/mixed set of handles
        // returns false without changing any shared or private state.
        [[nodiscard]] bool try_reset_quiescent() noexcept
        {
            auto *state = writers.front().owner_.get();
            const auto belongs = [state](const auto &endpoint) { return endpoint.owner_.get() == state; };
            if (!state || !std::ranges::all_of(writers, belongs) || !std::ranges::all_of(readers, belongs))
                return false;
            if (state->cursors.write.next.load(std::memory_order_relaxed) != state->cursors.read.next.load(std::memory_order_relaxed))
                return false;

            state->storage.clear_rows();
            state->cursors.reset();
            for (auto &writer : writers)
                writer.progress_ = {};
            for (auto &reader : readers)
                reader.progress_ = {};
            return true;
        }
    };

  private:
    template <std::size_t... W, std::size_t... R> static Endpoints make_endpoints(const std::shared_ptr<State> &state, std::index_sequence<W...>, std::index_sequence<R...>)
    {
        return {{Writer{state, W}...}, {Reader{state, R}...}};
    }

  public:
    [[nodiscard]] static Endpoints create()
    {
        return make_endpoints(std::make_shared_for_overwrite<State>(), std::make_index_sequence<Producers>{}, std::make_index_sequence<Consumers>{});
    }

    MaskedMpmcQueue() = delete;
};

} // namespace bring
