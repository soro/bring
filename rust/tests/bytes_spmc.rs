mod support;

use bring::buffers::spmc::{
    InlineHeaderSpmcByteRing, SizeWeightedSpmcByteRing, SpmcBroadcastByteRing,
};
use bring::{ReaderOf, WriterOf};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use support::Worker;

macro_rules! broadcast_tests {
    ($module:ident, $ring:ident) => {
        mod $module {
            use super::*;

            #[test]
            fn late_subscriber_during_fill_sees_no_partial_record() {
                type Ring = $ring<66, 2>;
                let (mut writer, subs): (WriterOf<Ring>, _) = Ring::create();
                let mut steady: ReaderOf<Ring> = subs.try_subscribe().unwrap();
                for n in 0..8 {
                    assert!(writer.try_write(&[n; 29]));
                    assert!(steady.try_consume(|r| assert_eq!(r, &[n; 29])));
                }
                let mut late = None;
                assert!(writer.try_write_with(13, |payload| {
                    payload.fill(42);
                    let mut new_reader = subs.try_subscribe().unwrap();
                    assert!(!new_reader.try_consume(|_| panic!("unpublished payload")));
                    late = Some(new_reader);
                }));
                for r in [&mut steady, late.as_mut().unwrap()] {
                    assert!(r.try_consume(|bytes| assert_eq!(bytes, &[42; 13])));
                    assert!(!r.try_consume(|_| panic!("writer idle")));
                }
            }

            #[test]
            fn stalled_borrow_blocks_reuse() {
                let (mut writer, subs) = $ring::<128, 2>::create();
                let mut slow = subs.try_subscribe().unwrap();
                let mut fast = subs.try_subscribe().unwrap();
                assert!(writer.try_write(&[23; 60]));
                assert!(fast.try_consume(|bytes| assert_eq!(bytes, &[23; 60])));
                thread::scope(|scope| {
                    let (entered, hold) = std::sync::mpsc::sync_channel(0);
                    let (resume, paused) = std::sync::mpsc::sync_channel(0);
                    scope.spawn(move || {
                        assert!(slow.try_consume(|bytes| {
                            entered.send(()).unwrap();
                            paused.recv().unwrap();
                            assert_eq!(bytes, &[23; 60]);
                        }));
                    });
                    hold.recv().unwrap();
                    assert!(writer.try_write(&[71; 60]));
                    assert!(fast.try_consume(|bytes| assert_eq!(bytes, &[71; 60])));
                    assert!(!writer.try_write_with(60, |_| panic!("overwrote pinned frame")));
                    resume.send(()).unwrap();
                });
                assert!(writer.try_write(&[11; 60]));
                assert!(fast.try_consume(|bytes| assert_eq!(bytes, &[11; 60])));
            }

            #[test]
            fn panicking_fill_and_consumer_can_retry_across_rollover() {
                let (mut writer, subs) = $ring::<128, 2>::create();
                let mut reader = subs.try_subscribe().unwrap();
                assert!(writer.try_write(&[0xfd; 60]));
                assert!(reader.try_consume(|_| {}));
                assert!(
                    catch_unwind(AssertUnwindSafe(|| {
                        writer.try_write_with(60, |bytes| {
                            bytes.fill(0xfc);
                            panic!("abandon");
                        })
                    }))
                    .is_err()
                );
                let mut late = subs.try_subscribe().unwrap();
                assert!(!reader.try_consume(|_| panic!("abandoned record")));
                assert!(writer.try_write(&[1, 2, 3]));
                assert!(
                    catch_unwind(AssertUnwindSafe(|| {
                        late.try_consume(|record| {
                            assert_eq!(record, &[1, 2, 3]);
                            panic!("retry this record");
                        });
                    }))
                    .is_err()
                );
                assert!(reader.try_consume(|record| assert_eq!(record, &[1, 2, 3])));
                assert!(late.try_consume(|record| assert_eq!(record, &[1, 2, 3])));
            }

            #[test]
            fn exact_fit_and_stale_headers_after_reuse() {
                let (mut writer, subs) = $ring::<66, 2>::create();
                let mut steady = subs.try_subscribe().unwrap();
                assert!(!writer.try_write_with(30, |_| panic!("oversize")));
                for len in [29, 29, 1, 0, 5, 3, 25, 26, 27, 28, 29, 29] {
                    let mut late = subs.try_subscribe().unwrap();
                    assert!(writer.try_write_with(len, |buf| buf.fill(0xfe)));
                    for r in [&mut steady, &mut late] {
                        assert!(r.try_consume(|bytes| {
                            assert_eq!(bytes.len(), len);
                            assert!(bytes.iter().all(|b| *b == 0xfe));
                        }));
                        assert!(!r.try_consume(|_| panic!("stale header")));
                    }
                }
            }

            #[test]
            fn registration_churn_observes_a_live_tail_on_each_incarnation() {
                // Five frames per segment. Reusing a segment between the
                // subscriber's initial load and pin CAS is an allowed race.
                let (mut writer, subs) = $ring::<80, 2>::create();
                let committed = std::sync::atomic::AtomicU32::new(0);
                let stop = AtomicBool::new(false);
                thread::scope(|scope| {
                    let subscriber = Worker::new("late subscriber", &stop);
                    let producer = scope.spawn(|| {
                        let worker = Worker::new("writer", &stop);
                        let mut seq = 0u32;
                        while !stop.load(Ordering::Relaxed) {
                            if writer.try_write(&seq.to_ne_bytes()) {
                                seq += 1;
                                committed.store(seq, Ordering::Release);
                                thread::yield_now();
                            } else if !worker.retry(seq) {
                                return;
                            }
                        }
                    });
                    let rounds = if cfg!(miri) { 4 } else { 200 };
                    'registrations: for round in 0..rounds {
                        let (mut reader, earliest) = loop {
                            let lower = committed.load(Ordering::Acquire);
                            if let Some(reader) = subs.try_subscribe() {
                                break (reader, lower);
                            }
                            if !subscriber.retry(format_args!("registration {round}")) {
                                break 'registrations;
                            }
                        };
                        // One publication can precede its update to committed.
                        let latest = committed.load(Ordering::Acquire) + 1;
                        let mut expected = None;
                        for offset in 0..4 {
                            while !reader.try_consume(|bytes| {
                                let seq = u32::from_ne_bytes(bytes.try_into().unwrap());
                                if let Some(expected) = expected {
                                    assert_eq!(seq, expected);
                                } else {
                                    assert!((earliest..=latest).contains(&seq));
                                }
                                expected = Some(seq + 1);
                            }) {
                                if !subscriber
                                    .retry(format_args!("registration {round}, offset {offset}"))
                                {
                                    break 'registrations;
                                }
                            }
                        }
                    }
                    stop.store(true, Ordering::Relaxed);
                    support::join(producer);
                });
            }

            #[test]
            fn mixed_sizes_broadcast_in_order_through_writer_shutdown() {
                let (mut writer, subs) = $ring::<4096, 4>::create();
                let readers = ["first reader", "second reader"]
                    .map(|name| (name, subs.try_subscribe().unwrap()));
                let count: u32 = if cfg!(miri) { 48 } else { 4000 };
                let lengths = [4, 124, 123, 128, 75, 509, 44];
                let cancelled = AtomicBool::new(false);
                thread::scope(|scope| {
                    let cancelled = &cancelled;
                    let writer_worker = Worker::new("writer", cancelled);
                    let readers = readers.map(|(name, mut reader)| {
                        scope.spawn(move || {
                            let worker = Worker::new(name, cancelled);
                            for seq in 0..count {
                                while !reader.try_consume(|bytes| {
                                    assert_eq!(bytes.len(), lengths[seq as usize % lengths.len()]);
                                    assert_eq!(bytes[..4], seq.to_ne_bytes());
                                    assert!(bytes[4..].iter().all(|b| *b == seq as u8));
                                }) {
                                    if !worker.retry(seq) {
                                        return;
                                    }
                                }
                            }
                        })
                    });
                    'records: for seq in 0..count {
                        while !writer.try_write_with(
                            lengths[seq as usize % lengths.len()],
                            |bytes| {
                                bytes[..4].copy_from_slice(&seq.to_ne_bytes());
                                bytes[4..].fill(seq as u8);
                            },
                        ) {
                            if !writer_worker.retry(seq) {
                                break 'records;
                            }
                        }
                    }
                    drop(writer);
                    for reader in readers {
                        support::join(reader);
                    }
                });
            }
        }
    };
}

broadcast_tests!(size_weighted, SizeWeightedSpmcByteRing);
broadcast_tests!(inline_header, SpmcBroadcastByteRing);

#[test]
fn default_broadcast_ring_uses_inline_headers() {
    use std::any::TypeId;
    assert_eq!(
        TypeId::of::<SpmcBroadcastByteRing<4096, 4>>(),
        TypeId::of::<InlineHeaderSpmcByteRing<4096, 4>>()
    );
}

#[test]
fn size_weighted_join_recovers_phase_from_acquired_prefix() {
    let (mut writer, subs) = SizeWeightedSpmcByteRing::<16384, 2>::create();
    let mut slow = subs.try_subscribe().unwrap();
    let sizes: Vec<_> = (0..96).map(|n| [0, 123, 124, 1][n % 4]).collect();
    for (n, &len) in sizes.iter().enumerate() {
        assert!(writer.try_write_with(len, |b| b.fill(n as u8)));
    }
    let mut late = subs.try_subscribe().unwrap();
    for (n, len) in [125, 2, 0, 124].into_iter().enumerate() {
        assert!(writer.try_write_with(len, |bytes| bytes.fill(n as u8)));
        assert!(late.try_consume(|bytes| assert_eq!(bytes, vec![n as u8; len])));
    }
    for (n, &len) in sizes.iter().enumerate() {
        assert!(slow.try_consume(|bytes| assert_eq!(bytes, vec![n as u8; len])));
    }
}
