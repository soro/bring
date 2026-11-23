#![cfg(not(feature = "loom"))]

use bring::queues::init::array_from_fn;
use bring::queues::spmc::SpmcBroadcastQueue;
use bring::queues::spsc::{BankedSpscQueue, TwoTierSpscQueue};
use std::panic::{AssertUnwindSafe, catch_unwind};

macro_rules! spsc_partial_batches {
    ($name:ident, $queue:ident) => {
        #[test]
        fn $name() {
            let (mut writer, mut reader) = $queue::<usize, 8, 2, 2>::create();
            assert_eq!(writer.produce_up_to(0, |_| panic!("zero request")), 0);
            assert_eq!(writer.produce_up_to(8, |_| {}), 0);
            let written = writer.produce_up_to(8, |batch| {
                assert_eq!(batch.remaining(), 8);
                batch.push(10);
                let dst = batch.spare_capacity_mut().as_mut_ptr().cast::<usize>();
                // SAFETY: the suffix has seven slots. Simulate a foreign writer that
                // initializes only the first two elements and reports its actual count.
                unsafe {
                    dst.write(11);
                    dst.add(1).write(12);
                    batch.advance(2);
                }
                assert_eq!(reader.try_pop(), None);
            });
            assert_eq!(written, 3);
            for value in 10..13 {
                assert_eq!(reader.try_pop(), Some(value));
            }
            assert_eq!(reader.try_pop(), None);
            let unwound = catch_unwind(AssertUnwindSafe(|| {
                writer.produce_up_to(8, |batch| {
                    assert_eq!(batch.remaining(), 5);
                    batch.push(99);
                    // SAFETY: out-of-bounds advances must panic before marking any slots.
                    unsafe { batch.advance(5) };
                })
            }));
            assert!(unwound.is_err());
            assert_eq!(reader.try_pop(), None);
            let written = writer.produce_up_to(8, |batch| {
                assert_eq!(batch.remaining(), 5);
                for value in 13..18 {
                    batch.push(value);
                }
            });
            assert_eq!(written, 5);
            assert_eq!(writer.produce_up_to(1, |_| panic!("full")), 0);
            assert_eq!(
                reader.consume_batch(8, |items| assert_eq!(items, [13, 14, 15, 16, 17])),
                5
            );
            // Both segments are now reusable and the next offer starts at physical slot zero.
            let written = writer.produce_up_to(8, |batch| {
                assert_eq!(batch.remaining(), 8);
                batch.push(18);
            });
            assert_eq!(written, 1);
            assert_eq!(reader.try_pop(), Some(18));
            assert_eq!(reader.try_pop(), None);
        }
    };
}

spsc_partial_batches!(
    banked_publishes_only_the_initialized_prefix,
    BankedSpscQueue
);
spsc_partial_batches!(
    two_tier_publishes_only_the_initialized_prefix,
    TwoTierSpscQueue
);

#[test]
fn partial_batch_emplacement_constructs_only_completed_items() {
    let (mut writer, mut reader) = BankedSpscQueue::<[u8; 128], 4>::create();
    let written = writer.produce_up_to(4, |batch| {
        let unwound = catch_unwind(AssertUnwindSafe(|| {
            batch.emplace(array_from_fn(|i| {
                assert!(i < 17);
                0
            }));
        }));
        assert!(unwound.is_err());
        assert_eq!(batch.remaining(), 4);
        batch.emplace(array_from_fn(|i| i as u8));
    });
    assert_eq!(written, 1);
    assert_eq!(reader.try_pop(), Some(std::array::from_fn(|i| i as u8)));
    assert_eq!(reader.try_pop(), None);
}

#[test]
fn broadcast_partial_batches_respect_segment_pins() {
    let (mut writer, joins) = SpmcBroadcastQueue::<usize, 8, 2, 2>::create();
    let mut first = joins.try_subscribe().unwrap();
    let mut slow = joins.try_subscribe().unwrap();
    let written = writer.produce_up_to(8, |batch| {
        assert_eq!(batch.remaining(), 4);
        batch.push(0);
        batch.push(1);
        assert_eq!(first.try_pop(), None);
    });
    assert_eq!(written, 2);
    let mut late = joins.try_subscribe().unwrap();
    assert_eq!(writer.produce_up_to(8, |_| {}), 0);
    assert_eq!(late.try_pop(), None);
    for (start, count) in [(2, 2), (4, 4)] {
        let written = writer.produce_up_to(8, |batch| {
            assert_eq!(batch.remaining(), count);
            for n in start..start + count {
                batch.push(n);
            }
        });
        assert_eq!(written, count);
    }
    for n in 0..8 {
        assert_eq!(first.try_pop(), Some(n));
        if n >= 2 {
            assert_eq!(late.try_pop(), Some(n));
        }
    }
    assert_eq!(writer.produce_up_to(1, |_| panic!("pinned segment")), 0);
    for n in 0..8 {
        assert_eq!(slow.try_pop(), Some(n));
    }
    let unwound = catch_unwind(AssertUnwindSafe(|| {
        writer.produce_up_to(2, |batch| {
            batch.push(77);
            panic!("producer stopped");
        })
    }));
    assert!(unwound.is_err());
    assert_eq!(first.try_pop(), None);
    assert_eq!(writer.produce_up_to(2, |batch| batch.push(8)), 1);
    for reader in [&mut first, &mut slow, &mut late] {
        assert_eq!(reader.try_pop(), Some(8));
        assert_eq!(reader.try_pop(), None);
    }
}
