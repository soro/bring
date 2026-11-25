#pragma once

#include <algorithm>
#include <bit>
#include <cstddef>

namespace bring
{

struct QueueOptions
{
    // Zero selects the queue's default. Publication blocks are measured in items.
    std::size_t reclamation_segments = 0;
    std::size_t publication_block = 0;
    std::size_t cache_line_size = 64;
};

struct SpmcPublicationBanks
{
    std::size_t bank_width = 0; // Consecutive records per bank. Zero selects the coarse publication stride.
    std::size_t bank_count = 0; // Zero selects up to eight banks that fit in one ring lap.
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
