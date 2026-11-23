//! Reliable single-writer broadcast of variable-length records. Each subscriber
//! starts at a committed tail and pins its current segment. A stalled reader can
//! stop the writer. Dropping the reader releases the pin.
//!
//! Both rings publish immediately, including the last frame before a writer
//! goes idle. Size-weighted banking packs frames at byte granularity. Inline
//! publication aligns each header and uses the header itself to publish.
//!
//! The arena is initialized once. A fill callback receives existing bytes that
//! may remain from an earlier record. It should write the entire payload. An
//! unwinding fill publishes nothing; an unwinding consumer can retry the record.
//!
//! # Configuration
//!
//! `BYTES` is the logical capacity for headers and payloads. `SEGMENTS` is
//! the number of independently reusable segments. It must be a power of two
//! of at least two and divide `BYTES` evenly. Each segment must have at least
//! four bytes and fewer than `u32::MAX` bytes. The largest payload fits in an
//! empty segment and is `BYTES / SEGMENTS - 4` bytes. Inline headers also
//! require alignment padding and space for a sentinel outside the logical capacity.

mod arena;
mod engine;
mod publication;

/// Packed variable-length frames. Eight banks are selected by a size-weighted record counter.
/// See the [byte capacity and segment count](self#configuration).
pub type SizeWeightedSpmcByteRing<const BYTES: usize, const SEGMENTS: usize> =
    engine::Ring<BYTES, SEGMENTS, publication::SizeWeighted>;

/// Four-byte-aligned frames that publish a length directly in each header.
/// See the [byte capacity and segment count](self#configuration).
pub type InlineHeaderSpmcByteRing<const BYTES: usize, const SEGMENTS: usize> =
    engine::Ring<BYTES, SEGMENTS, publication::InlineHeader>;

/// Endpoint types returned by [`SizeWeightedSpmcByteRing`].
pub mod size_weighted {
    pub type Writer<const B: usize, const S: usize> =
        super::engine::Writer<B, S, super::publication::SizeWeighted>;
    pub type Reader<const B: usize, const S: usize> =
        super::engine::Reader<B, S, super::publication::SizeWeighted>;
    pub type Subscriptions<const B: usize, const S: usize> =
        super::engine::Subscriptions<B, S, super::publication::SizeWeighted>;
}

/// Endpoint types returned by [`InlineHeaderSpmcByteRing`].
pub mod inline_header {
    pub type Writer<const B: usize, const S: usize> =
        super::engine::Writer<B, S, super::publication::InlineHeader>;
    pub type Reader<const B: usize, const S: usize> =
        super::engine::Reader<B, S, super::publication::InlineHeader>;
    pub type Subscriptions<const B: usize, const S: usize> =
        super::engine::Subscriptions<B, S, super::publication::InlineHeader>;
}
