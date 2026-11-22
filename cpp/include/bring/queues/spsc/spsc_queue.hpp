#pragma once

#include "bring/queues/spsc/banked_spsc_queue.hpp"
#include "bring/queues/spsc/two_tier_spsc_queue.hpp"

namespace bring
{

// The original public name selects banked publication.
template <typename T, std::size_t Capacity, QueueOptions Options = {}>
using SpscQueue = BankedSpscQueue<T, Capacity, Options>;

} // namespace bring
