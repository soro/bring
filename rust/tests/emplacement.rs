#![cfg(not(feature = "loom"))]

use bring::queues::{
    init::{InPlaceInit, array_from_fn},
    spmc::SpmcBroadcastQueue,
    spsc::SpscQueue,
};
use std::panic::{AssertUnwindSafe, catch_unwind};

#[derive(Clone, Copy)]
struct Frame {
    sequence: u32,
    payload: [u8; 2048],
    constructed_at: usize,
}

impl Frame {
    fn init(sequence: u32) -> InPlaceInit<Self, impl FnOnce(*mut Self)> {
        // SAFETY: all three fields are initialized. The payload is filled at
        // the field's final address without taking a reference to the frame.
        unsafe {
            InPlaceInit::from_raw(move |dst: *mut Self| {
                (&raw mut (*dst).sequence).write(sequence);
                (&raw mut (*dst).payload)
                    .cast::<u8>()
                    .write_bytes(sequence as u8, 2048);
                (&raw mut (*dst).constructed_at).write(dst.addr());
            })
        }
    }

    fn check(&self, sequence: u32) {
        assert_eq!(self.constructed_at, std::ptr::from_ref(self).addr());
        assert_eq!(self.sequence, sequence);
        assert!(self.payload.iter().all(|&b| b == sequence as u8));
    }
}

#[test]
fn spsc_constructs_large_records_at_the_read_address_including_after_reuse() {
    let (mut w, mut r) = SpscQueue::<Frame, 4>::create();
    for seq in 0..12 {
        assert!(w.try_emplace(Frame::init(seq)));
        assert_eq!(r.try_consume(|f| f.check(seq)), Some(()));
    }
}

#[test]
fn spmc_subscribers_borrow_the_constructed_record_in_place() {
    let (mut w, joins) = SpmcBroadcastQueue::<Frame, 4>::create();
    let mut a = joins.try_subscribe().unwrap();
    let mut b = joins.try_subscribe().unwrap();
    assert!(w.try_emplace(Frame::init(42)));
    assert_eq!(a.try_consume(|f| f.check(42)), Some(()));
    let sequence = b.try_consume(|f| {
        f.check(42);
        f.sequence
    });
    assert_eq!(sequence, Some(42));
    assert_eq!(
        b.try_consume(|_| panic!("empty reader called back")),
        None::<u32>
    );
}

#[test]
fn spsc_constructor_panic_and_full_queue_do_not_publish() {
    let (mut w, mut r) = SpscQueue::<[u8; 4], 2>::create();
    assert!(
        catch_unwind(AssertUnwindSafe(|| w.try_emplace(array_from_fn(|i| {
            assert!(i < 2, "stop with two initialized elements");
            99
        }))))
        .is_err()
    );
    assert_eq!(r.try_pop(), None);
    assert!(w.try_emplace(array_from_fn(|i| i as u8)));
    assert!(w.try_emplace(array_from_fn(|_| 7)));
    assert!(!w.try_emplace(array_from_fn(|_| panic!("full queue ran initializer"))));
    assert_eq!(r.try_pop(), Some([0, 1, 2, 3]));
    assert_eq!(r.try_pop(), Some([7; 4]));
}

#[test]
fn spmc_constructor_panic_preserves_tail_at_segment_boundary() {
    let (mut w, joins) = SpmcBroadcastQueue::<[u8; 4], 4, 2>::create();
    let mut r = joins.try_subscribe().unwrap();
    assert!(w.try_emplace(array_from_fn(|_| 1)));
    assert!(w.try_emplace(array_from_fn(|_| 2)));
    assert!(
        catch_unwind(AssertUnwindSafe(|| w.try_emplace(array_from_fn(|i| {
            assert!(i < 1, "stop after opening the successor");
            0
        }))))
        .is_err()
    );
    assert_eq!(r.try_pop(), Some([1; 4]));
    assert_eq!(r.try_pop(), Some([2; 4]));
    assert_eq!(r.try_pop(), None);
    let mut late = joins.try_subscribe().unwrap();
    assert!(w.try_emplace(array_from_fn(|_| 3)));
    assert_eq!(r.try_pop(), Some([3; 4]));
    assert_eq!(late.try_pop(), Some([3; 4]));
}

#[test]
fn spmc_lazy_push_skips_blocked_construction_and_recovers_after_a_panic() {
    let (mut writer, subscriptions) = SpmcBroadcastQueue::<u32, 4, 2, 1>::create();
    let mut reader = subscriptions.try_subscribe().unwrap();
    for value in 0..4 {
        assert!(writer.try_push_with(|| value));
    }
    assert!(!writer.try_push_with(|| panic!("blocked writer called constructor")));
    for value in 0..4 {
        assert_eq!(reader.try_pop(), Some(value));
    }

    let result = catch_unwind(AssertUnwindSafe(|| {
        writer.try_push_with(|| panic!("constructor failed after segment handoff"))
    }));
    assert!(result.is_err());
    assert_eq!(reader.try_pop(), None);
    let mut late = subscriptions.try_subscribe().unwrap();
    assert!(writer.try_push_with(|| 4));
    assert_eq!(reader.try_pop(), Some(4));
    assert_eq!(late.try_pop(), Some(4));
}
