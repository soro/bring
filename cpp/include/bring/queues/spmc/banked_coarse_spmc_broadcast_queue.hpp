#pragma once

#include "bring/queues/spmc/spmc_broadcast_queue.hpp"

namespace bring
{
// Completed strides rotate across coarse banks. A single exact tail publishes
// individual records and supplies the starting position for new subscribers.
template <typename T, std::size_t Capacity, QueueOptions Options = {}, SpmcPublicationBanks Banks = {}>
using BankedCoarseSpmcBroadcastQueue = detail::BasicSpmcBroadcastQueue<T, Capacity, detail::resolve_queue_options<Capacity, Options, 8>(), std::size_t, detail::SpmcPublication::banked_coarse, Banks>;
} // namespace bring
