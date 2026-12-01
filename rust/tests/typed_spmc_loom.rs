#![cfg(feature = "loom")]
use bring::queues::spmc::SpmcBroadcastQueue;
use loom::{model::Builder, thread};

#[test]
fn completed_block_and_partial_next_block_are_visible() {
    let mut model = Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let (mut writer, joins) = SpmcBroadcastQueue::<u32, 4, 2, 2>::create();
        let mut reader = joins.try_subscribe().unwrap();
        let producer = thread::spawn(move || {
            assert_eq!(writer.write_batch(&[10, 11]), 2);
            assert!(writer.try_push_with(|| 12));
        });
        let mut expected = 10;
        while let Some(value) = reader.try_pop() {
            assert_eq!(value, expected);
            expected += 1;
        }
        producer.join().unwrap();
        for value in expected..=12 {
            assert_eq!(reader.try_pop(), Some(value));
        }
        assert_eq!(reader.try_pop(), None);
    });
}

#[test]
fn protected_handoff_orders_payload_reuse() {
    let mut model = Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let (mut w, joins) = SpmcBroadcastQueue::<(usize, usize), 2>::create();
        let mut r = joins.try_subscribe().unwrap();
        w.try_push((0, !0)).unwrap();
        let worker = thread::spawn(move || {
            assert_eq!(r.try_pop(), Some((0, !0)));
            if let Some(v) = r.try_pop() {
                assert_eq!(v, (1, !1));
                thread::yield_now();
                if let Some(v) = r.try_pop() {
                    assert_eq!(v, (2, !2));
                }
            }
        });
        w.try_push((1, !1)).unwrap();
        let _ = w.try_push((2, !2));
        worker.join().unwrap();
    });
}

#[test]
fn join_racing_reuse_has_a_consistent_suffix() {
    let mut model = Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let (mut w, joins) = SpmcBroadcastQueue::<usize, 2>::create();
        w.try_push(0).unwrap();
        let worker = thread::spawn(move || {
            if let Some(mut r) = joins.try_subscribe()
                && let Some(v) = r.try_pop()
            {
                assert!((1..=2).contains(&v));
                if let Some(next) = r.try_pop() {
                    assert_eq!(next, v + 1);
                }
            }
        });
        w.try_push(1).unwrap();
        let _ = w.try_push(2);
        worker.join().unwrap();
    });
}

#[test]
fn writer_reuses_only_after_both_readers_handoff() {
    let mut model = Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let (mut w, joins) = SpmcBroadcastQueue::<usize, 2>::create();
        let readers = [
            joins.try_subscribe().unwrap(),
            joins.try_subscribe().unwrap(),
        ];
        w.try_push(10).unwrap();
        w.try_push(20).unwrap();
        let handles = readers.map(|mut r| {
            thread::spawn(move || {
                assert_eq!(r.try_pop(), Some(10));
                assert_eq!(r.try_pop(), Some(20));
                if let Some(third) = r.try_pop() {
                    assert_eq!(third, 30);
                }
            })
        });
        let _ = w.try_push(30);
        for handle in handles {
            handle.join().unwrap();
        }
    });
}
