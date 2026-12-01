//! Reliable single-writer broadcast of variable-length records. Each subscriber
//! starts at a committed tail and pins its current segment. A stalled reader can
//! stop the writer. Dropping the reader releases the pin.
//!
//! Both rings publish immediately, including the last frame before a writer
//! goes idle. [`SpmcBroadcastByteRing`] aligns each header and uses the header
//! itself to publish. [`SizeWeightedSpmcByteRing`] packs frames at byte
//! granularity and publishes their byte ends through banks.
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
//! Both ring types expose these byte counts as `CAPACITY`, `SEGMENT_SIZE`,
//! and `MAX_RECORD_SIZE`.
//!
//! # Endpoint operations
//!
//! Both ring types provide the same operations. Call [`create()`](Ring::create) on the
//! chosen type to obtain the only writer and a cloneable subscription handle.
//!
//! | Operation | Effect |
//! | --- | --- |
//! | [`subscriptions.try_subscribe()`](Subscriptions::try_subscribe) | Returns `Some(reader)` starting at the current committed tail. A failed registration returns `None` and can be retried. |
//! | [`writer.try_write(bytes)`](Writer::try_write) | Copies and publishes one record. Returns `false` if the record is too large or a subscriber prevents segment reuse. |
//! | [`writer.try_write_with(len, fill)`](Writer::try_write_with) | Lends `len` writable bytes to `fill` and publishes on return. On failure it returns `false` without invoking `fill`. |
//! | [`reader.try_consume(consume)`](Reader::try_consume) | Lends the next record as a byte slice and advances this reader when the callback returns. Returns `false` when no record is visible. |
//!
//! For variable-size input, check [`MAX_RECORD_SIZE`](Ring::MAX_RECORD_SIZE)
//! once before retrying. After that check a failed write can be retried as
//! subscribers advance.
//!
//! ```
//! use bring::{WriterOf, buffers::spmc::SpmcBroadcastByteRing};
//! type Feed = SpmcBroadcastByteRing<4096, 4>;
//!
//! fn publish(writer: &mut WriterOf<Feed>, record: &[u8]) -> Result<(), usize> {
//!     if record.len() > Feed::MAX_RECORD_SIZE {
//!         return Err(record.len());
//!     }
//!     while !writer.try_write(record) {
//!         std::thread::yield_now();
//!     }
//!     Ok(())
//! }
//!
//! let (mut writer, subscriptions) = Feed::create();
//! let mut reader = subscriptions.try_subscribe().unwrap();
//! let oversized = [0; Feed::MAX_RECORD_SIZE + 1];
//! assert_eq!(publish(&mut writer, &oversized), Err(oversized.len()));
//! assert_eq!(publish(&mut writer, b"quote"), Ok(()));
//! assert!(reader.try_consume(|record| assert_eq!(record, b"quote")));
//! ```

mod arena;
mod engine;
mod publication;

pub use engine::{Reader, Ring, Subscriptions, Writer};

/// Default byte ring for one writer broadcasting to every subscribed reader.
/// Publishes each record through its header, using [`InlineHeaderSpmcByteRing`].
/// Call [`create()`](Ring::create) for a writer and a cloneable subscription handle.
pub type SpmcBroadcastByteRing<const BYTES: usize, const SEGMENTS: usize> =
    InlineHeaderSpmcByteRing<BYTES, SEGMENTS>;

/// Packed variable-length frames. Eight banks are selected by a size-weighted record counter.
/// Choose the [capacity and segment count](self#configuration), then call
/// [`create()`](Ring::create). [`MAX_RECORD_SIZE`](Ring::MAX_RECORD_SIZE) gives the largest payload.
pub type SizeWeightedSpmcByteRing<const BYTES: usize, const SEGMENTS: usize> =
    engine::Ring<BYTES, SEGMENTS, publication::SizeWeighted>;

/// Four-byte-aligned frames that publish a length directly in each header.
/// Choose the [capacity and segment count](self#configuration), then call
/// [`create()`](Ring::create). [`MAX_RECORD_SIZE`](Ring::MAX_RECORD_SIZE) gives the largest payload.
pub type InlineHeaderSpmcByteRing<const BYTES: usize, const SEGMENTS: usize> =
    engine::Ring<BYTES, SEGMENTS, publication::InlineHeader>;

/// Endpoint types returned by [`SizeWeightedSpmcByteRing`].
pub mod size_weighted {
    /// Publishes packed frames with [`try_write`](super::Writer::try_write)
    /// or [`try_write_with`](super::Writer::try_write_with).
    pub type Writer<const B: usize, const S: usize> =
        super::engine::Writer<B, S, super::publication::SizeWeighted>;
    /// Borrows packed frames in order with [`try_consume`](super::Reader::try_consume).
    pub type Reader<const B: usize, const S: usize> =
        super::engine::Reader<B, S, super::publication::SizeWeighted>;
    /// Registers readers at the committed tail with [`try_subscribe`](super::Subscriptions::try_subscribe).
    pub type Subscriptions<const B: usize, const S: usize> =
        super::engine::Subscriptions<B, S, super::publication::SizeWeighted>;
}

/// Endpoint types returned by [`SpmcBroadcastByteRing`] and [`InlineHeaderSpmcByteRing`].
pub mod inline_header {
    /// Publishes frames through their headers with [`try_write`](super::Writer::try_write)
    /// or [`try_write_with`](super::Writer::try_write_with).
    pub type Writer<const B: usize, const S: usize> =
        super::engine::Writer<B, S, super::publication::InlineHeader>;
    /// Borrows frames in order with [`try_consume`](super::Reader::try_consume).
    pub type Reader<const B: usize, const S: usize> =
        super::engine::Reader<B, S, super::publication::InlineHeader>;
    /// Registers readers at the committed tail with [`try_subscribe`](super::Subscriptions::try_subscribe).
    pub type Subscriptions<const B: usize, const S: usize> =
        super::engine::Subscriptions<B, S, super::publication::InlineHeader>;
}
