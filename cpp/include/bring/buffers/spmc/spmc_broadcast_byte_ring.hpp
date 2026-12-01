#pragma once

#include "bring/buffers/spmc/inline_header_spmc_byte_ring.hpp"

namespace bring
{

/// Default broadcast byte ring. Each subscriber reads records published through their inline headers.
/// @see InlineHeaderSpmcByteRing::create(), InlineHeaderSpmcByteRing::Writer, InlineHeaderSpmcByteRing::Reader, InlineHeaderSpmcByteRing::Subscriptions
template <std::size_t CapacityBytes, std::size_t SegmentCount>
using SpmcBroadcastByteRing = InlineHeaderSpmcByteRing<CapacityBytes, SegmentCount>;

} // namespace bring
