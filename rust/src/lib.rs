//! Bounded ring queues and variable-length byte buffers.
//!
//! Move each endpoint to its worker. The queue or buffer owns the backing
//! storage for as long as any endpoint needs it.
//!
//! A single writer and reader can exchange values with [`queues::spsc::SpscQueue`].
//!
//! ```
//! # #[cfg(not(feature = "loom"))] {
//! use bring::{ReaderOf, WriterOf};
//! use bring::queues::spsc::SpscQueue;
//! type Queue = SpscQueue<u64, 1024>;
//! let (mut writer, mut reader): (WriterOf<Queue>, ReaderOf<Queue>) = Queue::create();
//! assert_eq!(writer.try_push(42), Ok(()));
//! assert_eq!(reader.try_consume(|item| *item), Some(42));
//! # }
//! ```
//!
//! For variable-length records, choose [`buffers::spsc::SpscByteRing`] for one
//! reader or [`buffers::spmc::SpmcBroadcastByteRing`] for broadcast. Broadcast
//! readers join at the committed tail. Subscribe before writing to receive the
//! first record.
//!
//! ```
//! use bring::buffers::spmc::SpmcBroadcastByteRing;
//! let (mut writer, subscriptions) = SpmcBroadcastByteRing::<4096, 4>::create();
//! let mut a = subscriptions.try_subscribe().unwrap();
//! let mut b = subscriptions.try_subscribe().unwrap();
//! assert!(writer.try_write_with(4, |out| out.copy_from_slice(b"tick")));
//! assert!(a.try_consume(|record| assert_eq!(record, b"tick")));
//! assert!(b.try_consume(|record| assert_eq!(record, b"tick")));
//! ```
//!
//! In an MPMC work-sharing queue, one reader claims each item. `MpmcQueue`
//! selects automatic rotation. Construct the value before pushing and process
//! the returned value after popping. A panic in that caller code leaves no
//! outstanding ticket.
//!
//! ```
//! # #[cfg(target_has_atomic = "64")] {
//! use bring::queues::mpmc::{MpmcQueue, TryPopError};
//! let queue = MpmcQueue::<u32, 1024, 2, 2>::create();
//! let [mut orders, mut cancels] = queue.writers;
//! orders.try_push(7).unwrap();
//! cancels.try_push(8).unwrap();
//!
//! // Both items are published. Move one reader to each worker to claim one apiece.
//! let workers = queue.readers.map(|mut reader| std::thread::spawn(move || loop {
//!     match reader.try_pop() {
//!         Ok(item) => return item,
//!         Err(TryPopError::Contended) => continue,
//!         Err(other) => panic!("expected a published item, got {other:?}"),
//!     }
//! }));
//! let mut received = workers.map(|worker| worker.join().unwrap());
//! received.sort_unstable();
//! assert_eq!(received, [7, 8]);
//! # }
//! ```
#![forbid(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

/// Fixed-size values for single-reader transfer, broadcast, or work sharing.
pub mod queues {
    pub mod init;
    #[cfg(target_has_atomic = "64")]
    pub mod mpmc;
    pub mod spmc;
    pub mod spsc;
    mod write_batch;
    pub use write_batch::WriteBatch;
}

/// Variable-length byte records for single-reader transfer or broadcast.
pub mod buffers {
    pub mod spmc;
    pub mod spsc;
}

/// The individual endpoints of a configured queue or byte ring.
pub trait EndpointTypes {
    /// An endpoint that publishes to the ring.
    type Writer;
    /// An endpoint that consumes from the ring.
    type Reader;
}

/// The writer type for a configured ring. For MPMC this is one producer.
pub type WriterOf<R> = <R as EndpointTypes>::Writer;

/// The reader type for a configured ring. For broadcast this is a subscribed
/// reader, and for MPMC it is one consumer.
pub type ReaderOf<R> = <R as EndpointTypes>::Reader;
