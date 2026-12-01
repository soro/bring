#![cfg(not(feature = "loom"))]
mod support;

use bring::queues::spmc::SpmcBroadcastQueue;
use bring::{ReaderOf, WriterOf};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
        })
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
        let delivered = r.try_consume(|v| {
            pinned_tx.send(()).unwrap();
            resume_rx.recv().unwrap();
            *v
        });
        assert_eq!(delivered, Some([1; 8]));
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
    const STEADY_RECORDS: usize = if cfg!(miri) { 64 } else { 40_000 };
    let (mut writer, joins) = SpmcBroadcastQueue::<[usize; 2], 32, 4, 4>::create();
    let mut steady = joins.try_subscribe().unwrap();
    let started = AtomicUsize::new(0);
    let completed = AtomicUsize::new(0);
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        let (started, completed, stop) = (&started, &completed, &stop);
        let subscriber = Worker::new("late subscriber", stop);
        let producer = scope.spawn(move || {
            let worker = Worker::new("writer", stop);
            let mut n = 0;
            while !stop.load(Ordering::Relaxed) {
                started.store(n + 1, Ordering::Release);
                if writer.try_push([n, !n]).is_ok() {
                    n += 1;
                    completed.store(n, Ordering::Release);
                } else if !worker.retry(n) {
                    return;
                }
            }
        });
        let steady_reader = scope.spawn(move || {
            let worker = Worker::new("steady reader", stop);
            for n in 0..STEADY_RECORDS {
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
        // Keep the writer running until every registration has delivered a first
        // item and its successors, even if the steady reader finishes early.
        let mut next_minimum = 0;
        'registrations: for round in 0..if cfg!(miri) { 4 } else { 2_000 } {
            let (mut reader, mut earliest) = loop {
                let lower = completed.load(Ordering::Acquire);
                if let Some(reader) = joins.try_subscribe() {
                    break (reader, lower.max(next_minimum));
                }
                if !subscriber.retry(format_args!("registration {round}")) {
                    break 'registrations;
                }
            };
            let mut latest = started.load(Ordering::Acquire);
            for _ in 0..4 {
                let [n, complement] = loop {
                    if let Some(record) = reader.try_pop() {
                        break record;
                    }
                    if !subscriber.retry(format_args!("registration {round}, record {earliest}")) {
                        break 'registrations;
                    }
                };
                assert_eq!(complement, !n);
                assert!(
                    (earliest..=latest).contains(&n),
                    "record {n} outside {earliest}..={latest}"
                );
                earliest = n + 1;
                latest = earliest;
            }
            next_minimum = earliest;
        }
        support::join(steady_reader);
        stop.store(true, Ordering::Relaxed);
        support::join(producer);
    });
}
