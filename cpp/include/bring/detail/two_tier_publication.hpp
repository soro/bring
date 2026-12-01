#pragma once

#include <atomic>
#include <concepts>
#include <cstddef>

namespace bring::detail
{

// With a one-item block the exact tail is also the completed-block boundary.
template <std::unsigned_integral Counter, std::size_t Capacity, std::size_t BlockSize, std::size_t CacheLineSize>
class TwoTierPublication
{
    struct alignas(CacheLineSize) Cursor
    {
        std::atomic<Counter> value{0};
    };
    static_assert(sizeof(Cursor) == CacheLineSize);

    Cursor cursors_[BlockSize == 1 ? 1 : 2];

    static bool available(Counter end, Counter pos) noexcept
    {
        // Map forward distances 1..Capacity to 0..Capacity-1, including at rollover.
        return static_cast<Counter>(end - pos - 1) < Capacity;
    }

  public:
    void publish(Counter end, std::size_t count) noexcept
    {
        cursors_[0].value.store(end, std::memory_order_release);
        if constexpr (BlockSize > 1)
        {
            // Publish the last completed block even if a batch crossed several boundaries.
            constexpr auto mask = BlockSize - 1;
            if ((end & mask) < count)
                cursors_[1].value.store(static_cast<Counter>(end & ~mask), std::memory_order_release);
        }
    }

    Counter acquire_tail() const noexcept { return cursors_[0].value.load(std::memory_order_acquire); }

    bool try_acquire(Counter pos, Counter &published) const noexcept
    {
        if constexpr (BlockSize > 1)
        {
            const auto boundary = cursors_[1].value.load(std::memory_order_acquire);
            if (available(boundary, pos))
            {
                published = boundary;
                return true;
            }
        }
        const auto tail = acquire_tail();
        if (!available(tail, pos))
            return false;
        published = tail;
        return true;
    }
};

} // namespace bring::detail
