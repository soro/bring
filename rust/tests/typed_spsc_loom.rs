#![cfg(feature = "loom")]

use bring::queues::init::array_from_fn;
use bring::queues::spsc::{BankedSpscQueue, TwoTierSpscQueue};
use loom::thread;

fn check(f: impl Fn() + Send + Sync + 'static) {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(f);
}

macro_rules! model_contract {
    ($module:ident, $policy:ident) => {
        mod $module {
            use super::*;

            #[test]
            fn reader_cannot_observe_partial_emplacement() {
                check(|| {
                    let (mut writer, mut reader) = $policy::<[u8; 2], 2>::create();
                    let producer = thread::spawn(move || {
                        assert!(writer.try_emplace(array_from_fn(|i| {
                            if i == 1 {
                                thread::yield_now();
                            }
                            10 + i as u8
                        })));
                    });
                    let first = reader.try_pop();
                    producer.join().unwrap();
                    assert_eq!(first.or_else(|| reader.try_pop()), Some([10, 11]));
                    assert_eq!(reader.try_pop(), None);
                });
            }

            #[test]
            fn payload_visibility_through_wrap_and_delayed_reclamation() {
                check(|| {
                    let (mut writer, mut reader) = $policy::<(u8, u8), 2>::create();
                    let producer = thread::spawn(move || {
                        for i in 0..3_u8 {
                            while writer.try_push((i, !i)).is_err() {
                                thread::yield_now();
                            }
                        }
                    });
                    for i in 0..3_u8 {
                        loop {
                            let item = reader.try_consume(|item| {
                                // Writer may reach its reuse check while the borrow lives.
                                thread::yield_now();
                                *item
                            });
                            if let Some(value) = item {
                                assert_eq!(value, (i, !i));
                                break;
                            }
                            thread::yield_now();
                        }
                    }
                    producer.join().unwrap();
                });
            }

            #[test]
            fn bulk_publication_and_cross_segment_borrow() {
                check(|| {
                    let (mut writer, mut reader) = $policy::<u32, 4, 2, 2>::create();
                    let producer = thread::spawn(move || {
                        assert_eq!(writer.push_slice(&[3, 4, 5, 6]), 4);
                        while writer.try_push(7).is_err() {
                            thread::yield_now();
                        }
                    });
                    let mut expected = 3;
                    while expected <= 7 {
                        if reader.consume_batch(4, |items| {
                            thread::yield_now();
                            for &v in items {
                                assert_eq!(v, expected);
                                expected += 1;
                            }
                        }) == 0
                        {
                            thread::yield_now();
                        }
                    }
                    producer.join().unwrap();
                });
            }
        }
    };
}
model_contract!(banked, BankedSpscQueue);
model_contract!(two_tier, TwoTierSpscQueue);
