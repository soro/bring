//! Bounded ring queues and variable-length byte buffers.
//!
//! The endpoints have private cursors. Transfer an endpoint between threads
//! by moving it. Each successful publication is visible without a later write.
#![forbid(unsafe_op_in_unsafe_fn)]

pub mod queues {
    #[cfg(target_has_atomic = "64")]
    pub mod mpmc;
    pub mod spmc;
    pub mod spsc;
}

pub mod buffers {
    pub mod spmc;
    pub mod spsc;
}
