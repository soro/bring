#![cfg(target_has_atomic = "64")]

use bring::queues::mpmc::{
    Endpoint, Endpoints, ManualResetMpmcQueue, MaskedMpmcQueue, MpmcQueue, RotatingMaskedMpmcQueue,
    TryPopError, TryPushError,
};
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn reset_requires_all_the_endpoints_of_one_empty_queue() {
    type Q = MaskedMpmcQueue<u32, 8, 2, 2, 4>;
    let mut q: Q = ManualResetMpmcQueue::create();
    let mut other = Q::create();
    std::mem::swap(&mut q.readers[1], &mut other.readers[0]);
    assert!(!q.try_reset_quiescent());
    assert!(!other.try_reset_quiescent());
    std::mem::swap(&mut q.readers[1], &mut other.readers[0]);
    for i in 0..19 {
        q.writers[i % 2].try_push(i as u32).unwrap();
        if i < 17 {
            assert_eq!(q.readers[i % 2].try_pop(), Ok(i as u32));
        }
    }
    assert!(!q.try_reset_quiescent());
    assert_eq!(q.readers[1].try_pop(), Ok(17));
    assert_eq!(q.readers[1].try_pop(), Ok(18));
    assert!(q.try_reset_quiescent());
    assert_eq!(q.readers[0].try_pop(), Err(TryPopError::Unavailable));
    for i in 0..8 {
        q.writers[i % 2].try_push(i as u32).unwrap();
    }
    assert_eq!(q.writers[1].try_push(9), Err(TryPushError::Unavailable(9)));
    for i in 0..8 {
        assert_eq!(q.readers[i % 2].try_pop(), Ok(i as u32));
    }
    // A fabricated bundle may consist entirely of same-queue endpoints yet
    // omit owners. This must never reset a queue that other threads can use.
    let [w0, mut w1] = q.writers;
    let [r0, mut r1] = q.readers;
    let mut subset = MaskedMpmcQueue::<u32, 8, 1, 1, 4> {
        writers: [w0],
        readers: [r0],
    };
    assert!(!subset.try_reset_quiescent());
    w1.try_push(7).unwrap();
    assert_eq!(r1.try_pop(), Ok(7));
}

#[test]
fn dormant_endpoints_cross_epochs_without_reusing_cached_permissions() {
    let mut q: RotatingMaskedMpmcQueue<u32, 4, 2, 2, 2, 1> = MpmcQueue::create();
    q.writers[0].try_push(0).unwrap();
    assert_eq!(q.readers[0].try_pop(), Ok(0));
    for i in 1..129 {
        if let Err(error) = q.writers[1].try_push(i) {
            assert_eq!(error, TryPushError::Contended(i));
            q.writers[1].try_push(i).unwrap();
        }
        match q.readers[1].try_pop() {
            Err(TryPopError::Contended) => assert_eq!(q.readers[1].try_pop(), Ok(i)),
            value => assert_eq!(value, Ok(i)),
        }
    }
    assert_eq!(q.readers[0].try_pop(), Err(TryPopError::Contended));
    assert_eq!(q.readers[0].try_pop(), Err(TryPopError::Unavailable));
    assert_eq!(
        q.writers[0].try_push(129),
        Err(TryPushError::Contended(129))
    );
    q.writers[0].try_push(129).unwrap();
    assert_eq!(q.readers[0].try_pop(), Ok(129));
}

fn concurrent_delivery<const LAPS: u64, const ROTATING: bool>(
    writers: [Endpoint<(usize, usize), 8, 4, LAPS, ROTATING, true>; 3],
    readers: [Endpoint<(usize, usize), 8, 4, LAPS, ROTATING, false>; 2],
) {
    let each = if cfg!(miri) { 16 } else { 4096 };
    let end = Instant::now() + Duration::from_secs(60);
    let result = thread::scope(|scope| {
        let mut receivers = Vec::new();
        for mut reader in readers {
            receivers.push(scope.spawn(move || {
                let mut received = Vec::new();
                while received.len() < 3 * each / 2 {
                    match reader.try_pop() {
                        Ok(message) => received.push(message),
                        Err(TryPopError::Contended | TryPopError::Unavailable) => {
                            assert!(Instant::now() < end, "reader timed out");
                            thread::yield_now();
                        }
                        Err(TryPopError::Exhausted) => panic!("unexpected exhaustion"),
                    }
                }
                received
            }));
        }
        for (producer, mut writer) in writers.into_iter().enumerate() {
            scope.spawn(move || {
                for n in 0..each {
                    while let Err(error) = writer.try_push((producer, n)) {
                        assert!(matches!(
                            error,
                            TryPushError::Unavailable(_) | TryPushError::Contended(_)
                        ));
                        assert!(Instant::now() < end, "writer timed out");
                        thread::yield_now();
                    }
                }
            });
        }
        receivers
            .into_iter()
            .map(|r| r.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut seen = vec![false; 3 * each];
    for messages in result {
        let mut sequence = [None; 3];
        for (producer, n) in messages {
            assert!(producer < 3 && n < each);
            assert!(!std::mem::replace(&mut seen[producer * each + n], true));
            assert!(sequence[producer].is_none_or(|old| old < n));
            sequence[producer] = Some(n);
        }
    }
    assert!(seen.iter().all(|&bit| bit));
}

#[test]
fn work_is_shared_exactly_once_and_in_producer_order() {
    let q = MaskedMpmcQueue::create();
    concurrent_delivery(q.writers, q.readers);
}

#[test]
fn short_epochs_rotate_under_concurrent_claims() {
    let q = Endpoints::<_, 8, 3, 2, 4, 1>::create();
    concurrent_delivery(q.writers, q.readers);
}
