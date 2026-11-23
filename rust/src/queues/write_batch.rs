use super::init::InPlaceInit;
use std::{mem::MaybeUninit, slice};

/// Contiguous, unpublished slots offered by a single producer's `produce_up_to`.
/// On normal return, the queue publishes exactly the prefix initialized through
/// this writer. If the callback panics, none of the batch is published.
///
/// A batch belongs to its own callback. Even nested calls on different queues
/// cannot exchange their batch writers:
///
/// ```compile_fail,E0521
/// use bring::queues::spsc::SpscQueue;
/// let (mut a, _) = SpscQueue::<u32, 8>::create();
/// let (mut b, _) = SpscQueue::<u32, 8>::create();
/// a.produce_up_to(2, |outer| {
///     b.produce_up_to(2, |inner| std::mem::swap(outer, inner));
/// });
/// ```
pub struct WriteBatch<'a, T: Copy> {
    slots: &'a mut [MaybeUninit<T>],
    initialized: usize,
}

impl<T: Copy> WriteBatch<'_, T> {
    // SAFETY: dst must be an aligned, exclusively writable range of count
    // contiguous slots in one allocation for the entire call to fill.
    #[inline]
    pub(super) unsafe fn fill(
        dst: *mut T,
        count: usize,
        fill: impl FnOnce(&mut WriteBatch<'_, T>),
    ) -> usize {
        // SAFETY: the caller owns the range. MaybeUninit permits unwritten slots.
        let slots = unsafe { slice::from_raw_parts_mut(dst.cast::<MaybeUninit<T>>(), count) };
        let mut batch = WriteBatch {
            slots,
            initialized: 0,
        };
        fill(&mut batch);
        batch.initialized
    }

    /// Number of additional items the callback can initialize.
    #[inline]
    pub fn remaining(&self) -> usize {
        self.slots.len() - self.initialized
    }

    /// Append a value to the prefix. Panics if the batch is full.
    #[inline]
    pub fn push(&mut self, value: T) {
        self.slots[self.initialized].write(value);
        self.initialized += 1;
    }

    /// Construct the next item at its final address. Panics if the batch is full.
    #[inline]
    pub fn emplace(&mut self, init: InPlaceInit<T, impl FnOnce(*mut T)>) {
        let dst = self.slots[self.initialized].as_mut_ptr();
        // SAFETY: this slot is exclusively borrowed and outside the initialized prefix.
        unsafe { init.write_to(dst) };
        self.initialized += 1;
    }

    /// Lend the contiguous suffix, for example to a synchronous foreign writer.
    /// Call [`advance`](Self::advance) for the number it actually initialized.
    #[inline]
    pub fn spare_capacity_mut(&mut self) -> &mut [MaybeUninit<T>] {
        &mut self.slots[self.initialized..]
    }

    /// Include the next `count` initialized slots in the prefix.
    ///
    /// # Panics
    /// Panics if `count` exceeds [`remaining`](Self::remaining).
    ///
    /// # Safety
    /// For an in-bounds count, the first `count` spare slots must now hold
    /// valid values of `T`. All foreign writes to these slots must have finished.
    #[inline]
    pub unsafe fn advance(&mut self, count: usize) {
        assert!(
            count <= self.remaining(),
            "batch advance exceeds remaining slots"
        );
        self.initialized += count;
    }
}
