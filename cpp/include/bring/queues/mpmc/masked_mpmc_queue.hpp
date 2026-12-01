#pragma once

#include "bring/queues/mpmc/detail/masked_mpmc_storage.hpp"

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

/// FIFO work queue with caller-scheduled ticket reset. Each item goes to one consumer.
/// Requires always-lock-free 64-bit atomics for ticket cursors and completion masks.
///
/// Consumers claim in FIFO order and may finish in a different order. A stalled
/// owner can hold up the head or prevent reuse of its slot. Keep each endpoint
/// on one thread at a time and synchronize handoff while idle. Moved-from
/// endpoints can be assigned or destroyed. Wait for its callback or payload constructor
/// to return before operating on, moving, or destroying an endpoint. A consumer's
/// borrow ends when its callback returns.
///
/// Each side can claim ticket_limit items between quiescent resets. With
/// 32 slots and 32 slots per block, the limit is 137,438,953,440 items.
///
/// @tparam T Unqualified, non-array payload object type with a trivial destructor.
/// @tparam Capacity Number of slots, a power of two.
/// @tparam Producers Number of writer endpoints, at least one.
/// @tparam Consumers Number of reader endpoints, at least one.
/// @tparam BlockSize Slots per completion mask, a power of two up to min(32, Capacity).
template <typename T, std::size_t Capacity, std::size_t Producers, std::size_t Consumers, std::size_t BlockSize = std::min(32uz, Capacity)> class MaskedMpmcQueue
{
  public:
    /// Outcome of one claim. Retry an unavailable operation when appropriate.
    enum class Result
    {
        success,     ///< The writer published or the reader consumed one item.
        unavailable, ///< No slot was claimable or another endpoint won the claim.
        exhausted    ///< This side has claimed all of its tickets. See Endpoints::try_reset_quiescent().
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
    /// Maximum number of items held in the ring.
    static constexpr std::size_t capacity = Capacity;
    /// Slots covered by one completion mask.
    static constexpr std::size_t block_size = BlockSize;
    /// Number of tickets available per side after creation or reset.
    static constexpr Ticket ticket_limit = Storage::ticket_limit;

    struct Endpoints;

    /// One move-only producer endpoint.
    class alignas(Storage::cache_line_size) Writer
    {
        friend class MaskedMpmcQueue;
        friend struct Endpoints;
        std::shared_ptr<State> owner_;
        typename Storage::CompletionRow *row_;
        typename Storage::LocalProgress progress_;
        Writer(const std::shared_ptr<State> &state, std::size_t id) noexcept : owner_(state), row_(&state->storage.ready_rows[id]) {}

      public:
        Writer(Writer &&) noexcept = default;
        Writer &operator=(Writer &&) noexcept = default;

        /// Claim a free slot, then construct the item there. A failed claim skips construction.
        template <typename... Args>
            requires std::is_nothrow_constructible_v<T, Args...>
        [[nodiscard]] Result try_emplace(Args &&...args) noexcept
        {
            assert(owner_);
            Ticket ticket;
            const auto result = progress_.template claim<true>(owner_->storage, owner_->cursors, *row_, ticket);
            if (result == Result::success)
            {
                std::construct_at(std::addressof(owner_->storage.payload[Storage::slot_index(ticket)].value), std::forward<Args>(args)...);
                progress_.mark_complete(ticket);
            }
            return result;
        }

        /// Claim a free slot and copy-construct the item there. For an implicitly copied
        /// union source overlapping another live member, use try_emplace() to construct the active member.
        [[nodiscard]] Result try_write(const T &value) noexcept
            requires std::is_nothrow_copy_constructible_v<T>
        {
            return try_emplace(value);
        }
    };

    /// One move-only consumer endpoint.
    class alignas(Storage::cache_line_size) Reader
    {
        friend class MaskedMpmcQueue;
        friend struct Endpoints;
        std::shared_ptr<State> owner_;
        typename Storage::CompletionRow *row_;
        typename Storage::LocalProgress progress_;
        Reader(const std::shared_ptr<State> &state, std::size_t id) noexcept : owner_(state), row_(&state->storage.released_rows[id]) {}

      public:
        Reader(Reader &&) noexcept = default;
        Reader &operator=(Reader &&) noexcept = default;

        /// Claim the next item and lend it to the nonthrowing callback until it returns.
        /// A failed claim leaves the callback uncalled.
        template <typename F>
            requires std::is_nothrow_invocable_v<F, const T &>
        [[nodiscard]] Result try_consume(F &&consume) noexcept
        {
            assert(owner_);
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

        /// Claim the next item and copy-assign it to value. A failed claim leaves value unchanged.
        /// If the union destination overlaps another live member, use try_consume() to copy the active member.
        [[nodiscard]] Result try_read(T &value) noexcept
            requires(std::is_trivially_copy_assignable_v<T> && std::is_nothrow_copy_assignable_v<T>)
        {
            return try_consume([&value](const T &source) noexcept { value = source; });
        }
    };

    /// The fixed set of participants. Distribute the writers and readers to their workers.
    struct Endpoints
    {
        std::array<Writer, Producers> writers; ///< Producer endpoints.
        std::array<Reader, Consumers> readers; ///< Consumer endpoints.

        /// Restart ticket numbering on an empty ring and restore the endpoints' local progress.
        /// Synchronize with every endpoint owner and let all calls and callbacks finish
        /// before reset. Synchronize again before resuming use. Returns false and leaves
        /// the ring intact if it still holds items or the set of endpoints is incomplete or mixed.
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
    /// Allocate an empty ring and create all of its writer and reader endpoints.
    [[nodiscard]] static Endpoints create()
    {
        return make_endpoints(std::make_shared_for_overwrite<State>(), std::make_index_sequence<Producers>{}, std::make_index_sequence<Consumers>{});
    }

    MaskedMpmcQueue() = delete;
};

} // namespace bring
