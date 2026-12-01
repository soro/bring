#pragma once

#include "bring/queues/mpmc/detail/masked_mpmc_storage.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <type_traits>
#include <utility>

namespace bring
{

/// FIFO work queue with automatic ticket rotation. Each item goes to one consumer.
/// Requires always-lock-free 64-bit atomics for ticket cursors and completion masks.
///
/// Consumers claim in FIFO order and may finish in a different order. A stalled
/// owner can hold up the head or prevent reuse of its slot. Keep each endpoint
/// on one thread at a time and synchronize handoff while idle. Moved-from
/// endpoints can be assigned or destroyed. Wait for its callback or payload constructor
/// to return before operating on, moving, or destroying an endpoint. A consumer's
/// borrow ends when its callback returns.
///
/// @tparam T Unqualified, non-array payload object type with a trivial destructor.
/// @tparam Capacity Number of slots, a power of two.
/// @tparam Producers Number of writer endpoints, at least one.
/// @tparam Consumers Number of reader endpoints, at least one.
/// @tparam BlockSize Slots per completion mask, a power of two up to min(32, Capacity).
/// @tparam EpochLaps Whole laps per epoch. Zero selects the largest supported interval.
template <class T, std::size_t Capacity, std::size_t Producers, std::size_t Consumers, std::size_t BlockSize = std::min(32uz, Capacity), std::uint64_t EpochLaps = 0> class RotatingMaskedMpmcQueue
{
    using Storage = detail::MaskedMpmcStorage<T, Capacity, Producers, Consumers, BlockSize>;
    using Ticket = typename Storage::Ticket;
    using CursorPair = typename Storage::CursorPair;
    using CompletionRow = typename Storage::CompletionRow;
    static_assert(EpochLaps <= Storage::ticket_limit / Capacity, "Epoch does not fit in the lap tag or ticket counter");

  public:
    /// Maximum number of items held in the ring.
    static constexpr std::size_t capacity = Capacity;
    /// Slots covered by one completion mask.
    static constexpr std::size_t block_size = BlockSize;
    /// Number of tickets a side can claim before the next epoch.
    static constexpr Ticket epoch_ticket_limit = EpochLaps == 0 ? Storage::ticket_limit : EpochLaps * Capacity;

    /// Outcome of one claim. Retry an unavailable operation when appropriate.
    enum class Result
    {
        success,     ///< The writer published or the reader consumed one item.
        unavailable  ///< No item transferred. Claims can also fail while cursors rotate or rebind.
    };

  private:
    static constexpr std::size_t endpoint_count = Producers + Consumers;

    struct State : Storage
    {
        std::array<CursorPair, endpoint_count + 1> pairs;
        std::atomic_flag rotation_in_progress{};
        std::size_t active_pair_index = 0;
        // Each endpoint keeps its binding even when idle or abandoned. The
        // rotation flag protects the per-pair counts and the active index.
        std::array<std::size_t, endpoint_count + 1> binding_counts{endpoint_count};

#if __has_cpp_attribute(gnu::cold)
        [[gnu::cold]]
#endif
        bool try_advance_epoch(CursorPair *&bound_pair) noexcept
        {
            if (rotation_in_progress.test_and_set(std::memory_order_acquire))
                return false;
            struct ReleaseOnExit
            {
                std::atomic_flag &flag;
                ~ReleaseOnExit() { flag.clear(std::memory_order_release); }
            } release{rotation_in_progress};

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

    /// @public
    /// Operations exposed by the Writer and Reader aliases. Use those aliases to name an endpoint.
    template <bool Writing> class alignas(Storage::cache_line_size) Endpoint
    {
        friend class RotatingMaskedMpmcQueue;
        std::shared_ptr<State> owner_;
        CursorPair *cursors_;
        CompletionRow *row_;
        typename Storage::LocalProgress progress_;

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

        /// Claim a free slot, then construct the item there. A failed claim skips construction.
        template <class... Args>
            requires(Writing && std::is_nothrow_constructible_v<T, Args...>)
        [[nodiscard]] Result try_emplace(Args &&...args) noexcept
        {
            assert(owner_);
            Ticket ticket;
            if (!claim(ticket))
                return Result::unavailable;
            std::construct_at(std::addressof(owner_->payload[Storage::slot_index(ticket)].value), std::forward<Args>(args)...);
            progress_.mark_complete(ticket);
            return Result::success;
        }

        /// Claim a free slot and copy-construct the item there. For an implicitly copied
        /// union source overlapping another live member, use try_emplace() to construct the active member.
        [[nodiscard]] Result try_write(const T &value) noexcept
            requires(Writing && std::is_nothrow_copy_constructible_v<T>)
        {
            return try_emplace(value);
        }

        /// Claim the next item and lend it to the nonthrowing callback until it returns.
        /// A failed claim leaves the callback uncalled.
        template <class F>
            requires(!Writing && std::is_nothrow_invocable_v<F, const T &>)
        [[nodiscard]] Result try_consume(F &&consume) noexcept
        {
            assert(owner_);
            Ticket ticket;
            if (!claim(ticket))
                return Result::unavailable;
            const T &value = owner_->payload[Storage::slot_index(ticket)].value;
            std::invoke(std::forward<F>(consume), value);
            progress_.mark_complete(ticket);
            return Result::success;
        }

        /// Claim the next item and copy-assign it to value. A failed claim leaves value unchanged.
        /// If the union destination overlaps another live member, use try_consume() to copy the active member.
        [[nodiscard]] Result try_read(T &value) noexcept
            requires(!Writing && std::is_trivially_copy_assignable_v<T> && std::is_nothrow_copy_assignable_v<T>)
        {
            return try_consume([&value](const T &item) noexcept { value = item; });
        }
    };

  public:
    /// Producer endpoint. See Endpoint::try_emplace() and Endpoint::try_write().
    using Writer = Endpoint<true>;
    /// Consumer endpoint. See Endpoint::try_consume() and Endpoint::try_read().
    using Reader = Endpoint<false>;

    /// The fixed set of participants. Distribute the writers and readers to their workers.
    struct Endpoints
    {
        std::array<Writer, Producers> writers; ///< Producer endpoints.
        std::array<Reader, Consumers> readers; ///< Consumer endpoints.
    };

  private:
    template <std::size_t... W, std::size_t... R> static Endpoints make_endpoints(const std::shared_ptr<State> &state, std::index_sequence<W...>, std::index_sequence<R...>)
    {
        return {{Writer(state, state->ready_rows[W])...}, {Reader(state, state->released_rows[R])...}};
    }

  public:
    /// Allocate an empty ring and create all of its writer and reader endpoints.
    [[nodiscard]] static Endpoints create()
    {
        return make_endpoints(std::make_shared_for_overwrite<State>(), std::make_index_sequence<Producers>{}, std::make_index_sequence<Consumers>{});
    }

    RotatingMaskedMpmcQueue() = delete;
};
} // namespace bring
