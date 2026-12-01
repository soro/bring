#pragma once

#include "bring/queues/mpmc/rotating_masked_mpmc_queue.hpp"

namespace bring
{

/// Default MPMC work queue with automatic ticket rotation.
/// @see RotatingMaskedMpmcQueue::create(), RotatingMaskedMpmcQueue::Writer, RotatingMaskedMpmcQueue::Reader
template <typename T, std::size_t Capacity, std::size_t Producers, std::size_t Consumers, std::size_t BlockSize = std::min(32uz, Capacity), std::uint64_t EpochLaps = 0>
using MpmcQueue = RotatingMaskedMpmcQueue<T, Capacity, Producers, Consumers, BlockSize, EpochLaps>;

} // namespace bring
