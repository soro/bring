#pragma once

#include "bring/spsc_queue.hpp"

namespace bring::experimental
{

// Compatibility spelling for the original two-tier experiment.
template <typename T, std::size_t Capacity, QueueOptions Options = {}>
using DualCursorSpscQueue = TwoTierSpscQueue<T, Capacity, Options>;

} // namespace bring::experimental
