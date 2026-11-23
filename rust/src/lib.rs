//! Bounded ring queues and variable-length byte buffers.
//!
//! Move each endpoint to its worker. The queue or buffer owns the backing
//! storage for as long as any endpoint needs it.
//!
//! A single writer and reader can exchange values with [`queues::spsc::SpscQueue`].
//!
//! ```
//! # #[cfg(not(feature = "loom"))] {
//! use bring::queues::spsc::SpscQueue;
//! let (mut writer, mut reader) = SpscQueue::<u64, 1024>::create();
//! assert_eq!(writer.try_push(42), Ok(()));
//! assert_eq!(reader.try_consume(|item| *item), Some(42));
//! # }
//! ```
//!
//! Broadcast readers join at the committed tail. Subscribe before writing to
//! receive the first record.
//!
//! ```
//! use bring::buffers::spmc::InlineHeaderSpmcByteRing;
//! let (mut writer, subscriptions) = InlineHeaderSpmcByteRing::<4096, 4>::create();
//! let mut a = subscriptions.try_subscribe().unwrap();
//! let mut b = subscriptions.try_subscribe().unwrap();
//! assert!(writer.try_write_with(4, |out| out.copy_from_slice(b"tick")));
//! assert!(a.try_consume(|record| assert_eq!(record, b"tick")));
//! assert!(b.try_consume(|record| assert_eq!(record, b"tick")));
//! ```
//!
//! In a work-sharing queue, one reader claims each item.
//!
//! ```
//! # #[cfg(target_has_atomic = "64")] {
//! use bring::queues::mpmc::{RotatingMaskedMpmcQueue, TryPopError};
//! let mut q = RotatingMaskedMpmcQueue::<u32, 1024, 2, 2>::create();
//! assert_eq!(q.writers[0].try_push(7), Ok(()));
//! assert_eq!(q.readers[1].try_pop(), Ok(7));
//! assert_eq!(q.readers[0].try_pop(), Err(TryPopError::Unavailable));
//! # }
//! ```
#![forbid(unsafe_op_in_unsafe_fn)]

pub mod queues {
    pub mod init;
    #[cfg(target_has_atomic = "64")]
    pub mod mpmc;
    pub mod spmc;
    pub mod spsc;
    mod write_batch;
    pub use write_batch::WriteBatch;
}

pub mod buffers {
    pub mod spmc;
    pub mod spsc;
}
