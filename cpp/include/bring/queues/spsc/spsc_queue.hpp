#pragma once

#include "bring/queues/spsc/banked_spsc_queue.hpp"
#include "bring/queues/spsc/two_tier_spsc_queue.hpp"

namespace bring
{

/// Default SPSC queue. See BankedSpscQueue for the factory and endpoint operations.
template <typename T, std::size_t Capacity, QueueOptions Options = {}>
using SpscQueue = BankedSpscQueue<T, Capacity, Options>;

} // namespace bring
