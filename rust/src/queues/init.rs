//! Construct an item at its final address in a single-producer queue.

use std::marker::PhantomData;

/// A one-shot initializer for one queue slot. The writer calls it only after
/// acquiring exclusive access and publishes the item only on normal return.
///
/// Use [`array_from_fn`] for an array. A record type can expose a safe named
/// constructor by encapsulating its field initialization in [`Self::from_raw`].
pub struct InPlaceInit<T: Copy, F: FnOnce(*mut T)> {
    initialize: F,
    destination: PhantomData<fn(*mut T)>,
}

impl<T: Copy, F: FnOnce(*mut T)> InPlaceInit<T, F> {
    /// Wrap a function that constructs a value at the supplied address.
    ///
    /// # Safety
    ///
    /// Given an aligned, exclusively writable slot for one `T`, the function
    /// must initialize a valid `T` there before returning normally. It must
    /// treat the initial contents as uninitialized, leave neighboring slots
    /// untouched and refrain from accessing the slot after the call. A panic
    /// leaves the item unpublished. Queue payloads are `Copy`, so partially
    /// written fields need no destruction.
    #[inline]
    pub unsafe fn from_raw(initialize: F) -> Self {
        Self {
            initialize,
            destination: PhantomData,
        }
    }

    /// The caller must supply an aligned slot with exclusive write access for
    /// one `T` for the duration of the call.
    #[inline]
    pub(crate) unsafe fn write_to(self, destination: *mut T) {
        (self.initialize)(destination);
    }
}

/// Construct an array element by element in the destination slot. The function
/// is called in index order. No temporary array is required.
///
/// ```
/// # #[cfg(not(feature = "loom"))] {
/// use bring::queues::{init::array_from_fn, spsc::SpscQueue};
///
/// let (mut writer, mut reader) = SpscQueue::<[u8; 1024], 4>::create();
/// assert!(writer.try_emplace(array_from_fn(|i| i as u8)));
/// assert_eq!(reader.try_consume(|bytes| bytes[511]), Some(255));
/// # }
/// ```
#[inline]
pub fn array_from_fn<T: Copy, const N: usize>(
    mut make: impl FnMut(usize) -> T,
) -> InPlaceInit<[T; N], impl FnOnce(*mut [T; N])> {
    // SAFETY: the array's elements are contiguous. We write each exactly once
    // before returning, including the empty range when N is zero.
    unsafe {
        InPlaceInit::from_raw(move |array: *mut [T; N]| {
            for index in 0..N {
                array.cast::<T>().add(index).write(make(index));
            }
        })
    }
}
