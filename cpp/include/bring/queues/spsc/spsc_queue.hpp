#pragma once

#include "bring/queues/spsc/banked_spsc_queue.hpp"
#include "bring/queues/spsc/two_tier_spsc_queue.hpp"

namespace bring
{

/// Default SPSC queue with two-tier publication.
/// @see detail::BasicDualCursorSpscQueue::create(), detail::BasicDualCursorSpscQueue::Writer, detail::BasicDualCursorSpscQueue::Reader
template <typename T, std::size_t Capacity, QueueOptions Options = {}>
using SpscQueue = TwoTierSpscQueue<T, Capacity, Options>;

} // namespace bring
