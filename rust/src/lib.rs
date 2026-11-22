#![forbid(unsafe_op_in_unsafe_fn)]

pub mod queues {
    pub mod spsc {
        pub mod block_array;
        pub mod single_cursor;
        pub mod two_tier;
    }
}

// Preserve the original module paths for existing callers.
pub use queues::spsc::{
    block_array as spsc_queue_block_array, single_cursor as spsc_queue_single_cursor,
    two_tier as spsc_queue,
};
