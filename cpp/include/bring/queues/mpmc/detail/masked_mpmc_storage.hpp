#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>

namespace bring::detail
{

enum class MaskedMpmcResult
{
    success,
    unavailable,
    exhausted // This side has already claimed the last ticket of its current cursor pair.
};

// The payload and per-endpoint completion rows are independent of claim-cursor lifetime.
template <typename T, std::size_t Capacity, std::size_t Producers, std::size_t Consumers, std::size_t BlockSize, typename Result = MaskedMpmcResult> struct MaskedMpmcStorage
{
    static_assert(std::is_object_v<T> && !std::is_array_v<T> && std::is_same_v<T, std::remove_cv_t<T>>);
    static_assert(std::is_trivially_destructible_v<T>, "Unconsumed payload destruction is not tracked");
    static_assert(std::has_single_bit(Capacity));
    static_assert(std::has_single_bit(BlockSize) && BlockSize <= 32 && BlockSize <= Capacity);
    static_assert(Producers > 0 && Consumers > 0);

    using Ticket = std::uint64_t;
    using CompletionWord = std::uint64_t;
    using Mask = std::uint32_t;
    static_assert(std::atomic<Ticket>::is_always_lock_free, "Bring MPMC queues require always-lock-free 64-bit atomics");

    static constexpr std::size_t cache_line_size = 64;
    static constexpr Ticket max_ticket = std::numeric_limits<Ticket>::max();
    static constexpr CompletionWord full_block_mask = (CompletionWord{1} << BlockSize) - 1;
    static constexpr Ticket ticket_limit = std::min<Ticket>(max_ticket >> BlockSize, max_ticket / Capacity) * Capacity;

    struct alignas(cache_line_size) ClaimCursor
    {
        std::atomic<Ticket> next{0};
    };
    struct CursorPair
    {
        ClaimCursor write;
        ClaimCursor read;

        // The caller excludes any pending claim against these particular cursors.
        void reset() noexcept
        {
            write.next.store(0, std::memory_order_relaxed);
            read.next.store(0, std::memory_order_relaxed);
        }
    };

    static constexpr std::size_t blocks_per_lap = Capacity / BlockSize;
    static_assert(blocks_per_lap <= std::numeric_limits<std::size_t>::max() / (2 * sizeof(std::atomic<CompletionWord>)));
    struct alignas(cache_line_size) CompletionRow
    {
        // Store consecutive blocks of each lap together. The two banks retain the
        // old suffix while slots in its released prefix enter the next lap.
        std::array<std::atomic<CompletionWord>, 2 * blocks_per_lap> words{};
    };

    union Slot
    {
        T value;
        Slot() noexcept {} // The writer starts the member's lifetime after claiming its slot.
    };
    static_assert(sizeof(Slot) == sizeof(T));

    std::array<CompletionRow, Producers> ready_rows;
    std::array<CompletionRow, Consumers> released_rows;
    alignas(std::max(cache_line_size, alignof(T))) std::array<Slot, Capacity> payload;

    static constexpr std::size_t slot_index(Ticket ticket) noexcept
    {
        return ticket & (Capacity - 1);
    }

    static constexpr std::size_t word_index(Ticket ticket) noexcept
    {
        return (ticket / BlockSize) & (2 * blocks_per_lap - 1);
    }

    template <std::size_t Participants> static Mask acquire_mask(const std::array<CompletionRow, Participants> &rows, Ticket peer_ticket) noexcept
    {
        const auto index = word_index(peer_ticket);
        const Ticket lap = peer_ticket / Capacity;
        Mask observed = 0;
        for (const auto &row : rows)
        {
            const CompletionWord word = row.words[index].load(std::memory_order_acquire);
            if ((word >> BlockSize) == lap)
                observed |= static_cast<Mask>(word & full_block_mask);
        }
        return observed;
    }

    // Each bit acquired here follows the reader's last payload access, even
    // when the final ticket was claimed before some earlier callback finished.
    bool final_lap_retired(Ticket epoch_limit) const noexcept
    {
        for (Ticket block = epoch_limit - Capacity; block < epoch_limit; block += BlockSize)
            if (acquire_mask(released_rows, block) != full_block_mask)
                return false;
        return true;
    }

    void clear_rows() noexcept
    {
        // Old, pre-CAS scans may still be reading these words during automatic
        // rotation. Their pinned, saturated claim cursor rejects their tickets.
        const auto clear = [](auto &rows) noexcept
        {
            for (auto &row : rows)
                for (auto &word : row.words)
                    word.store(0, std::memory_order_relaxed);
        };
        clear(ready_rows);
        clear(released_rows);
    }

    struct LocalProgress
    {
        // Exclusive upper bound on a range this endpoint can attempt to claim.
        Ticket cached_claim_end = 0;
        // This block's lap tag and the bits completed by this endpoint.
        CompletionWord completion_word = 0;
        std::atomic<CompletionWord> *completion_target = nullptr;

        template <bool Writing, Ticket EpochLimit = ticket_limit> Result claim(const MaskedMpmcStorage &storage, CursorPair &cursors, CompletionRow &own_row, Ticket &ticket) noexcept
        {
            static_assert(EpochLimit >= Capacity && EpochLimit <= ticket_limit && EpochLimit % Capacity == 0);
            auto &next = Writing ? cursors.write.next : cursors.read.next;
            ticket = next.load(std::memory_order_relaxed);
            if (ticket >= cached_claim_end)
            {
                if (ticket == EpochLimit)
                    return Result::exhausted;

                const Ticket block_begin = ticket & ~Ticket(BlockSize - 1);
                Ticket end;
                if constexpr (Writing)
                {
                    if (ticket < Capacity)
                        end = block_begin + BlockSize;
                    else
                        end = ticket + std::countr_one(acquire_mask(storage.released_rows, ticket - Capacity) >> (ticket % BlockSize));
                }
                else
                    end = ticket + std::countr_one(acquire_mask(storage.ready_rows, ticket) >> (ticket % BlockSize));
                if (ticket == end)
                    return Result::unavailable;

                // The prior bound lies inside or just past its block. At or
                // before this block's start it cannot refer to this block.
                if (cached_claim_end <= block_begin)
                {
                    completion_word = (ticket / Capacity) << BlockSize;
                    completion_target = &own_row.words[word_index(ticket)];
                }
                cached_claim_end = end;
            }
            // Acquiring peer rows orders payload access. The CAS assigns the ticket to one endpoint.
            // On a lost claim, the endpoint can still use its certified prefix.
            return next.compare_exchange_strong(ticket, ticket + 1, std::memory_order_relaxed) ? Result::success : Result::unavailable;
        }

        void mark_complete(Ticket ticket) noexcept
        {
            completion_word |= Mask{1} << (ticket % BlockSize);
            completion_target->store(completion_word, std::memory_order_release);
        }
    };
};

} // namespace bring::detail
