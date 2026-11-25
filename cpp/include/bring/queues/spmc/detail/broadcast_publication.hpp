#pragma once

#include "bring/queues/queue_options.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <concepts>
#include <cstddef>

namespace bring::detail
{

enum class SpmcPublication
{
    two_tier,
    banked_coarse,
    banked_pairs
};

template <std::size_t Capacity, QueueOptions Geometry, std::unsigned_integral Counter, SpmcPublication Layout, SpmcPublicationBanks Banks> class BroadcastPublication
{
    static constexpr auto stride = Geometry.publication_block;
    static constexpr bool banked = Layout != SpmcPublication::two_tier;
    static constexpr bool paired = Layout == SpmcPublication::banked_pairs;
    static constexpr auto max_default_banks = banked ? 8uz : 1uz;

  public:
    static constexpr auto bank_width = Banks.bank_width ? Banks.bank_width : stride;
    static constexpr auto bank_count = Banks.bank_count ? Banks.bank_count : std::min(max_default_banks, Capacity / bank_width);
    static constexpr auto line_count = bank_count + (paired ? bank_count : 1uz);

  private:
    static_assert(std::has_single_bit(bank_width) && stride <= bank_width && bank_width <= Capacity, "bank_width must be a power of two from publication_block through Capacity");
    static_assert(std::has_single_bit(bank_count) && bank_count <= Capacity / bank_width, "bank_count must be a power of two whose bank rotation fits within Capacity");
    static_assert(banked || bank_count == 1);

    struct alignas(Geometry.cache_line_size) Cursor
    {
        std::atomic<Counter> value{0};
    };
    static_assert(sizeof(Cursor) == Geometry.cache_line_size);
    // The baseline retains its original exact-then-coarse layout. Banked layouts
    // place all coarse lines first so fine and coarse can use the same index.
    static constexpr auto coarse_offset = banked ? 0uz : 1uz;
    static constexpr auto fine_offset = banked ? bank_count : 0uz;
    std::array<Cursor, line_count> lines_;

    static constexpr std::size_t bank_index(Counter pos) noexcept
    {
        return (pos / bank_width) & (bank_count - 1);
    }

    static constexpr bool has_items(Counter end, Counter pos) noexcept
    {
        // Subtract one to test the forward distances [1, Capacity] in one comparison.
        return static_cast<Counter>(end - pos - 1) < Capacity;
    }

    // At least one record is covered. Every touched bank receives one store even
    // when a batch crosses a whole rotation, keeping old generations bounded.
    static void publish_banks(Cursor *banks, Counter begin, std::size_t count, Counter frontier) noexcept
    {
        const auto touched = 1 + ((begin & (bank_width - 1)) + count - 1) / bank_width;
        const auto distinct = std::min(touched, bank_count);
        const auto first = bank_index(begin);
        for (std::size_t i = 0; i < distinct; ++i)
            banks[(first + i) & (bank_count - 1)].value.store(frontier, std::memory_order_release);
    }

  public:
    void publish_one(Counter begin, Counter end) noexcept
    {
        auto *bank = lines_.data() + bank_index(begin);
        auto &fine = paired ? bank[fine_offset] : lines_[fine_offset];
        fine.value.store(end, std::memory_order_release);
        if ((end & (stride - 1)) == 0)
            bank[coarse_offset].value.store(end, std::memory_order_release);
    }

    void publish(Counter begin, std::size_t count) noexcept
    {
        const auto end = static_cast<Counter>(begin + count);
        if constexpr (paired)
            publish_banks(lines_.data() + fine_offset, begin, count, end);
        else
            lines_[fine_offset].value.store(end, std::memory_order_release);

        const auto partial = end & (stride - 1);
        if (partial < count)
        {
            const auto boundary = static_cast<Counter>(end & ~(stride - 1));
            if constexpr (banked)
                publish_banks(lines_.data(), begin, count - partial, boundary);
            else
                lines_[coarse_offset].value.store(boundary, std::memory_order_release);
        }
    }

    bool refresh(Counter pos, Counter &published) const noexcept
    {
        const auto *bank = lines_.data() + bank_index(pos);
        const auto boundary = bank[coarse_offset].value.load(std::memory_order_acquire);
        if (has_items(boundary, pos))
        {
            published = boundary;
            return true;
        }
        const auto &fine = paired ? bank[fine_offset] : lines_[fine_offset];
        const auto tail = fine.value.load(std::memory_order_acquire);
        if (!has_items(tail, pos))
            return false;
        published = tail;
        return true;
    }

    // Admission already pins the segment starting at begin. Its release-open
    // orders prior bank writes, and the writer cannot lap that segment while
    // we scan. Only committed ends in the forward capacity window can win.
    Counter subscription_tail(Counter begin) const noexcept
    {
        if constexpr (!paired)
            return lines_[fine_offset].value.load(std::memory_order_acquire);
        else
        {
            Counter farthest = 0;
            for (std::size_t i = 0; i < bank_count; ++i)
            {
                const auto observed = lines_[fine_offset + i].value.load(std::memory_order_acquire);
                const auto distance = static_cast<Counter>(observed - begin);
                if (distance <= Capacity && distance > farthest)
                    farthest = distance;
            }
            return static_cast<Counter>(begin + farthest);
        }
    }
};

} // namespace bring::detail
