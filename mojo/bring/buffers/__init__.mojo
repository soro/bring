"""Bounded buffers for variable-length records."""

from .spmc import InlineHeaderSpmcByteRing, SizeWeightedSpmcByteRing
from .spsc import CachedRecordBankedSpscByteRing, RecordBankedSpscByteRing
