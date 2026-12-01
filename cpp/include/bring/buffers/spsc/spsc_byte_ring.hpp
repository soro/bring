#pragma once

#include "bring/buffers/spsc/record_banked_spsc_byte_ring.hpp"

namespace bring
{

/// Default SPSC byte ring with record-banked publication and cached segment addresses.
/// @see detail::BasicSpscByteRing::create(), detail::BasicSpscByteRing::Writer, detail::BasicSpscByteRing::Reader
template <std::size_t CapacityBytes, std::size_t SegmentCount, RecordBanking Banking = {}>
using SpscByteRing = CachedRecordBankedSpscByteRing<CapacityBytes, SegmentCount, Banking>;

} // namespace bring
