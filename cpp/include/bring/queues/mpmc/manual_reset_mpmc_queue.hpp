#pragma once

#include "bring/queues/mpmc/masked_mpmc_queue.hpp"

namespace bring
{

/// MPMC work queue with caller-scheduled ticket reset at quiescence.
/// @see MaskedMpmcQueue::create(), MaskedMpmcQueue::Writer, MaskedMpmcQueue::Reader, MaskedMpmcQueue::Endpoints::try_reset_quiescent()
template <typename T, std::size_t Capacity, std::size_t Producers, std::size_t Consumers, std::size_t BlockSize = std::min(32uz, Capacity)>
using ManualResetMpmcQueue = MaskedMpmcQueue<T, Capacity, Producers, Consumers, BlockSize>;

} // namespace bring
