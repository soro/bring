#![cfg(not(feature = "loom"))]
use bring::queues::spsc::{BankedSpscQueue, TwoTierSpscQueue};
use std::panic::{AssertUnwindSafe, catch_unwind};

macro_rules! contract {
    ($module:ident, $policy:ident) => {
        mod $module {
            use super::*;
            #[test]
            fn scalar_read_keeps_a_boundary_borrow_live_until_return() {
                let (mut writer, mut reader) = $policy::<usize, 4, 2>::create();
                assert_eq!(writer.push_slice(&[0, 1, 2, 3]), 4);
                assert!(!writer.try_push_with(|| panic!("full ring called constructor")));
                assert_eq!(reader.try_pop(), Some(0));
                reader.release();
                assert_eq!(writer.try_push(4), Err(4));
                assert_eq!(
                    reader.try_consume(|v| {
                        assert_eq!(writer.try_push(4), Err(4));
                        *v
                    }),
                    Some(1)
                );
                assert_eq!(writer.try_push(4), Err(4));
                reader.release();
                assert!(writer.try_push(4).is_ok());
                drop(writer);
                assert_eq!(reader.try_pop(), Some(2));
                assert_eq!(reader.try_pop(), Some(3));
                assert_eq!(reader.try_pop(), Some(4));
                assert_eq!(reader.try_pop(), None);
            }

            #[test]
            fn publishes_batches_crossing_many_blocks_and_wrapping_physical_end() {
                let (mut writer, mut reader) = $policy::<usize, 64, 4, 1>::create();
                assert_eq!(writer.produce_batch(64, |i| i), 64);
                assert_eq!(
                    reader.consume_batch(35, |v| assert!(v.iter().copied().eq(0..35))),
                    35
                );
                // Two complete segments out of 35 values can be reclaimed.
                assert_eq!(writer.produce_batch(64, |i| 64 + i), 32);
                assert_eq!(
                    reader.consume_batch(64, |v| assert!(v.iter().copied().eq(35..64))),
                    29
                );
                assert_eq!(
                    reader.consume_batch(64, |v| assert!(v.iter().copied().eq(64..96))),
                    32
                );
                assert_eq!(reader.consume_batch(1, |_| panic!("empty callback")), 0);
                assert_eq!(writer.produce_batch(0, |_| panic!("empty fill")), 0);
            }

            #[test]
            fn panicking_client_does_not_commit_partial_production_or_consumption() {
                let (mut writer, mut reader) = $policy::<usize, 8, 2, 2>::create();
                assert!(
                    catch_unwind(AssertUnwindSafe(
                        || writer.try_push_with(|| panic!("constructor"))
                    ))
                    .is_err()
                );
                assert!(
                    catch_unwind(AssertUnwindSafe(|| writer.produce_batch(8, |i| {
                        assert!(i < 3);
                        i
                    })))
                    .is_err()
                );
                assert_eq!(reader.try_pop(), None);
                assert_eq!(writer.push_slice(&[10, 11, 12, 13]), 4);
                assert!(
                    catch_unwind(AssertUnwindSafe(
                        || reader.try_consume(|_| panic!("callback"))
                    ))
                    .is_err()
                );
                assert!(
                    catch_unwind(AssertUnwindSafe(
                        || reader.consume_batch(4, |_| panic!("batch"))
                    ))
                    .is_err()
                );
                assert_eq!(
                    reader.consume_batch(4, |items| assert_eq!(items, [10, 11, 12, 13])),
                    4
                );
            }

            #[test]
            fn concurrent_reader_preserves_sequence_across_bank_and_segment_reuse() {
                let (mut writer, mut reader) = $policy::<(u32, u32), 64, 4, 2>::create();
                std::thread::scope(|scope| {
                    scope.spawn(move || {
                        for seq in 0..16_384_u32 {
                            while writer.try_push((seq, !seq)).is_err() {
                                std::thread::yield_now();
                            }
                        }
                    });
                    for seq in 0..16_384_u32 {
                        let value = loop {
                            if let Some(value) = reader.try_pop() {
                                break value;
                            }
                            std::thread::yield_now();
                        };
                        assert_eq!(value, (seq, !seq));
                    }
                });
            }
        }
    };
}
contract!(banked, BankedSpscQueue);
contract!(two_tier, TwoTierSpscQueue);
