#pragma once

#include "bring/queues/spmc/spmc_broadcast_queue.hpp"

namespace bring
{
// Each bank has an isolated coarse line and an isolated exact line. Readers
// compute the bank on refill. Registration scans exact lines while pinned.
template <typename T, std::size_t Capacity, QueueOptions Options = {}, SpmcPublicationBanks Banks = {}>
using BankedSpmcBroadcastQueue = detail::BasicSpmcBroadcastQueue<T, Capacity, detail::resolve_queue_options<Capacity, Options, 8>(), std::size_t, detail::SpmcPublication::banked_pairs, Banks>;
} // namespace bring
