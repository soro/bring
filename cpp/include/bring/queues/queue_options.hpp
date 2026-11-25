#pragma once

#include <algorithm>
#include <bit>
#include <cstddef>

/// Bounded queues and variable-length byte rings.
namespace bring
{

/// Compile-time layout options for the typed SPSC and SPMC queues.
struct QueueOptions
{
    /// Power of two between two and capacity. Zero selects the smaller of four and capacity.
    std::size_t reclamation_segments = 0;
    /// Power-of-two block length in items, up to one segment. Zero selects up to
    /// 64 items for SPSC or eight for broadcast, capped at the segment length.
    std::size_t publication_block = 0;
    /// Power-of-two cache-line size in bytes used to isolate shared control variables.
    std::size_t cache_line_size = 64;
};

namespace detail
{
template <std::size_t Capacity, QueueOptions Options, std::size_t DefaultBlock>
consteval QueueOptions resolve_queue_options()
{
    static_assert(Capacity >= 2 && std::has_single_bit(Capacity), "Capacity must be a power of two of at least two items");
    static_assert(std::has_single_bit(Options.cache_line_size), "cache_line_size must be a power of two");

    constexpr auto segments = Options.reclamation_segments ? Options.reclamation_segments : std::min(4uz, Capacity);
    constexpr bool valid_segments = segments >= 2 && segments <= Capacity && std::has_single_bit(segments);
    if constexpr (valid_segments)
    {
        constexpr auto segment_size = Capacity / segments;
        constexpr auto block = Options.publication_block ? Options.publication_block : std::min(DefaultBlock, segment_size);
        static_assert(std::has_single_bit(block) && block <= segment_size, "publication_block must be a power of two that fits in a reclamation segment");
        return {segments, block, Options.cache_line_size};
    }
    else
    {
        static_assert(valid_segments, "reclamation_segments must be a power of two between two and Capacity");
    }
}
} // namespace detail

} // namespace bring
