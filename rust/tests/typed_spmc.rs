#![cfg(not(feature = "loom"))]
mod support;

use bring::queues::spmc::SpmcBroadcastQueue;
use bring::{ReaderOf, WriterOf};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::AtomicBool;
use std::sync::mpsc;
use std::thread;
use support::Worker;

#[test]
fn joins_at_live_tail_even_when_it_is_exactly_at_a_segment_boundary() {
    type Queue = SpmcBroadcastQueue<usize, 8, 2, 2>;
    let (mut w, joins): (WriterOf<Queue>, _) = Queue::create();
    let mut first: ReaderOf<Queue> = joins.try_subscribe().unwrap();
    assert_eq!(w.write_batch(&[0, 1, 2, 3, 4]), 4);
    let mut late = joins.try_subscribe().unwrap();
    assert_eq!(late.try_pop(), None);
    assert_eq!(w.try_push(4), Ok(()));
    for n in 0..5 {
        assert_eq!(first.try_pop(), Some(n));
    }
    assert_eq!(late.try_pop(), Some(4));
    assert_eq!(first.try_pop(), None);
    drop(w);
    drop(joins);
    assert_eq!(late.try_pop(), None);
}

#[test]
fn bounded_batches_backpressure_and_reader_outlives_writer() {
    let (mut w, joins) = SpmcBroadcastQueue::<u32, 8>::create();
    let mut fast = joins.try_subscribe().unwrap();
    let slow = joins.try_subscribe().unwrap();
    for n in (0..8).step_by(2) {
        assert_eq!(w.write_batch(&[n, n + 1, n + 2]), 2);
    }
    for n in (0..8).step_by(2) {
        assert_eq!(fast.consume_batch(8, |v| assert_eq!(v, &[n, n + 1])), 2);
    }
    assert_eq!(w.try_push(8), Err(8));
    drop(slow);
    w.try_push(8).unwrap();
    drop(w);
    drop(joins);
    assert_eq!(fast.try_pop(), Some(8));
    assert_eq!(fast.try_pop(), None);
}

#[test]
fn panic_during_borrow_keeps_the_slot_and_releases_nothing() {
    let (mut w, joins) = SpmcBroadcastQueue::<usize, 2>::create();
    let mut r = joins.try_subscribe().unwrap();
    w.try_push(11).unwrap();
    w.try_push(12).unwrap();
    let unwound = catch_unwind(AssertUnwindSafe(|| {
        r.try_consume(|v| {
            assert_eq!(*v, 11);
            panic!("consumer stopped");
        });
    }));
    assert!(unwound.is_err());
    assert_eq!(w.try_push(13), Err(13));
    assert_eq!(r.try_pop(), Some(11));
    assert_eq!(r.try_pop(), Some(12));
    w.try_push(13).unwrap();
    assert_eq!(r.try_pop(), Some(13));
}

#[test]
fn callback_prevents_reuse_until_its_segment_is_released() {
    let (mut w, joins) = SpmcBroadcastQueue::<[u64; 8], 2>::create();
    let mut r = joins.try_subscribe().unwrap();
    w.try_push([1; 8]).unwrap();
    let (pinned_tx, pinned_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let worker = thread::spawn(move || {
        assert!(r.try_consume(|v| {
            pinned_tx.send(()).unwrap();
            resume_rx.recv().unwrap();
            assert_eq!(*v, [1; 8]);
        }));
        assert_eq!(r.try_pop(), Some([2; 8]));
    });
    pinned_rx.recv().unwrap();
    w.try_push([2; 8]).unwrap();
    assert_eq!(w.try_push([3; 8]), Err([3; 8]));
    resume_tx.send(()).unwrap();
    worker.join().unwrap();
    assert_eq!(w.try_push([3; 8]), Ok(()));
}

#[test]
fn concurrent_late_joins_receive_complete_consecutive_suffixes() {
    const TOTAL: usize = if cfg!(miri) { 64 } else { 40_000 };
    let (mut writer, joins) = SpmcBroadcastQueue::<[usize; 2], 32, 4, 4>::create();
    let mut steady = joins.try_subscribe().unwrap();
    // Start one subscriber before the producer, and let it join repeatedly
    // throughout the run. Stop each wait at the known final record.
    let first = joins.try_subscribe().unwrap();
    let cancelled = AtomicBool::new(false);
    thread::scope(|scope| {
        let cancelled = &cancelled;
        let producer = scope.spawn(move || {
            let worker = Worker::new("writer", cancelled);
            for n in 0..TOTAL {
                while writer.try_push([n, !n]).is_err() {
                    if !worker.retry(n) {
                        return;
                    }
                }
            }
        });
        let steady_reader = scope.spawn(move || {
            let worker = Worker::new("steady reader", cancelled);
            for n in 0..TOTAL {
                loop {
                    if let Some(record) = steady.try_pop() {
                        assert_eq!(record, [n, !n]);
                        break;
                    }
                    if !worker.retry(n) {
                        return;
                    }
                }
            }
        });
        let worker = Worker::new("late subscriber", cancelled);
        let mut first = Some(first);
        let mut expected = None;
        // Sixty-four bounded attempts per registration let the churn reader
        // finish naturally if it joins immediately after the last publication.
        'registrations: for attempt in 0..if cfg!(miri) { 4 } else { 2_000 } {
            let mut reader = match first.take().or_else(|| joins.try_subscribe()) {
                Some(r) => r,
                None => continue,
            };
            let mut previous = None;
            for _ in 0..64 {
                let Some([n, complement]) = reader.try_pop() else {
                    if !worker.retry(attempt) {
                        break 'registrations;
                    }
                    continue;
                };
                assert_eq!(complement, !n);
                assert!(n < TOTAL);
                if let Some(prev) = previous {
                    assert_eq!(n, prev + 1);
                }
                if let Some(minimum) = expected {
                    assert!(n >= minimum);
                }
                previous = Some(n);
                expected = Some(n + 1);
            }
        }
        support::join(producer);
        support::join(steady_reader);
    });
}
