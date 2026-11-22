#![cfg(feature = "loom")]

use bring::queues::spsc::two_tier::SpscQueue;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Payload {
    seq: usize,
    check: usize,
}

impl Payload {
    fn new(seq: usize) -> Self {
        Self {
            seq,
            check: seq ^ 0xa5a5_a5a5,
        }
    }

    fn assert_valid(self, expected: usize) {
        assert_eq!(self.seq, expected);
        assert_eq!(self.check, expected ^ 0xa5a5_a5a5);
    }
}

fn check<F>(f: F)
where
    F: Fn() + Send + Sync + 'static,
{
    let mut builder = loom::model::Builder::new();
    builder.max_threads = 3;
    builder.max_branches = 100_000;
    builder.preemption_bound = Some(3);
    builder.check(f);
}

#[test]
fn publish_visibility_and_in_order_transfer() {
    check(|| {
        let endpoints = SpscQueue::<Payload, 4, 2>::create_endpoints();
        let mut writer = endpoints.writer;
        let mut reader = endpoints.reader;

        let writer_thread = loom::thread::spawn(move || {
            assert!(writer.try_write(Payload::new(0)));
            assert!(writer.try_write(Payload::new(1)));
        });

        let reader_thread = loom::thread::spawn(move || {
            for expected in 0..2 {
                loop {
                    if let Some(value) = reader.poll() {
                        value.assert_valid(expected);
                        break;
                    }
                    loom::thread::yield_now();
                }
            }

            assert!(reader.poll().is_none());
        });

        writer_thread.join().unwrap();
        reader_thread.join().unwrap();
    });
}

#[test]
fn concurrent_wraparound_respects_backpressure() {
    check(|| {
        let endpoints = SpscQueue::<Payload, 2, 2>::create_endpoints();
        let mut writer = endpoints.writer;
        let mut reader = endpoints.reader;

        assert!(writer.try_write(Payload::new(0)));
        assert!(writer.try_write(Payload::new(1)));
        assert!(!writer.try_write(Payload::new(2)));

        reader.poll().unwrap().assert_valid(0);
        assert!(!writer.try_write(Payload::new(2)));
        reader.poll().unwrap().assert_valid(1);
        assert!(writer.try_write(Payload::new(2)));

        reader.poll().unwrap().assert_valid(2);
    });
}

#[test]
fn writer_first_creation_preserves_initial_backlog() {
    check(|| {
        let instance = SpscQueue::<Payload, 4, 2>::create();
        let mut writer = instance.writer;

        assert!(writer.try_write(Payload::new(0)));
        assert!(writer.try_write(Payload::new(1)));
        assert!(writer.try_write(Payload::new(2)));
        assert!(writer.try_write(Payload::new(3)));
        assert!(!writer.try_write(Payload::new(4)));

        // SAFETY: this is the first and only reader created for the queue.
        let mut reader = unsafe { instance.queue.get_reader() };

        for expected in 0..4 {
            reader.poll().unwrap().assert_valid(expected);
        }
        assert!(reader.poll().is_none());
    });
}

#[test]
fn writer_cannot_lap_unread_reader() {
    check(|| {
        let endpoints = SpscQueue::<Payload, 4, 2>::create_endpoints();
        let mut writer = endpoints.writer;
        let mut reader = endpoints.reader;

        assert!(writer.try_write(Payload::new(0)));
        assert!(writer.try_write(Payload::new(1)));
        assert!(writer.try_write(Payload::new(2)));
        assert!(writer.try_write(Payload::new(3)));
        assert!(!writer.try_write(Payload::new(4)));

        reader.poll().unwrap().assert_valid(0);
        assert!(!writer.try_write(Payload::new(4)));

        reader.poll().unwrap().assert_valid(1);
        assert!(!writer.try_write(Payload::new(4)));

        reader.poll().unwrap().assert_valid(2);
        assert!(writer.try_write(Payload::new(4)));
    });
}

#[test]
fn read_view_releases_segment_on_next_poll_after_boundary() {
    check(|| {
        let endpoints = SpscQueue::<Payload, 4, 2>::create_endpoints();
        let mut writer = endpoints.writer;
        let mut reader = endpoints.reader;

        assert!(writer.try_write(Payload::new(0)));
        assert!(writer.try_write(Payload::new(1)));
        assert!(writer.try_write(Payload::new(2)));
        assert!(writer.try_write(Payload::new(3)));
        assert!(!writer.try_write(Payload::new(4)));

        let first = reader.poll_view().unwrap();
        first.assert_valid(0);
        assert!(!writer.try_write(Payload::new(4)));
        drop(first);
        assert!(!writer.try_write(Payload::new(4)));

        let second = reader.poll_view().unwrap();
        second.assert_valid(1);
        assert!(!writer.try_write(Payload::new(4)));
        drop(second);

        assert!(!writer.try_write(Payload::new(4)));
        let third = reader.poll_view().unwrap();
        third.assert_valid(2);
        assert!(writer.try_write(Payload::new(4)));
    });
}

#[test]
fn allocation_guard_publishes_only_after_write() {
    check(|| {
        let endpoints = SpscQueue::<Payload, 4, 2>::create_endpoints();
        let mut writer = endpoints.writer;
        let mut reader = endpoints.reader;

        drop(writer.try_allocate().unwrap());
        assert!(reader.poll_view().is_none());

        writer.try_allocate().unwrap().write(Payload::new(0));
        reader.poll_view().unwrap().assert_valid(0);
    });
}

#[test]
fn catch_up_then_new_write_is_visible() {
    check(|| {
        let endpoints = SpscQueue::<Payload, 4, 2>::create_endpoints();
        let mut writer = endpoints.writer;
        let mut reader = endpoints.reader;

        assert!(writer.try_write(Payload::new(0)));
        reader.poll().unwrap().assert_valid(0);
        assert!(reader.poll().is_none());

        assert!(writer.try_write(Payload::new(1)));
        reader.poll().unwrap().assert_valid(1);
        assert!(reader.poll().is_none());
    });
}

#[test]
fn reader_drop_releases_backpressure() {
    check(|| {
        let endpoints = SpscQueue::<Payload, 4, 2>::create_endpoints();
        let mut writer = endpoints.writer;
        let reader = endpoints.reader;

        assert!(writer.try_write(Payload::new(0)));
        assert!(writer.try_write(Payload::new(1)));
        assert!(writer.try_write(Payload::new(2)));
        assert!(writer.try_write(Payload::new(3)));
        assert!(!writer.try_write(Payload::new(4)));

        drop(reader);

        assert!(writer.try_write(Payload::new(4)));
    });
}
