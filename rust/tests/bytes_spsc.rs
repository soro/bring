mod support;

use bring::buffers::spsc::{
    CachedRecordBankedSpscByteRing, Reader, RecordBankedSpscByteRing, RecordBanking, SpscByteRing,
    Writer,
};
use bring::{ReaderOf, WriterOf};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::AtomicBool;
use std::thread;
use support::Worker;

const SIZES: [usize; 12] = [0, 1, 9, 30, 4, 11, 2, 6, 47, 1, 3, 61];

fn set_frame(seq: usize, bytes: &mut [u8]) {
    for (i, byte) in bytes.iter_mut().enumerate() {
        *byte = (seq ^ (seq >> 8) ^ (i * 31)) as u8;
    }
}

fn check_frame(seq: usize, bytes: &[u8]) {
    assert_eq!(bytes.len(), SIZES[seq % SIZES.len()]);
    for (i, byte) in bytes.iter().enumerate() {
        assert_eq!(*byte, (seq ^ (seq >> 8) ^ (i * 31)) as u8);
    }
}

fn callbacks_and_reclamation<const K: usize>(
    mut writer: Writer<130, 2, 2, 4, K>,
    mut reader: Reader<130, 2, 2, 4, K>,
) {
    assert!(!reader.try_consume(|_| panic!("delivered an empty ring")));
    assert!(!writer.try_write_with(62, |_| panic!("accepted an oversize frame")));
    assert!(!writer.try_write_with(usize::MAX, |_| panic!("length overflow")));
    assert!(writer.try_write(&[]));
    assert!(writer.try_write_with(57, |out| {
        assert!(reader.try_consume(|bytes| assert!(bytes.is_empty())));
        assert!(!reader.try_consume(|_| panic!("published during fill")));
        out.fill(0x83);
    })); // Exactly fills segment zero.
    let write_panic = catch_unwind(AssertUnwindSafe(|| {
        writer.try_write_with(61, |out| {
            out.fill(0x54);
            panic!("interrupted first fill after rollover");
        })
    }));
    assert!(write_panic.is_err());
    let read_panic = catch_unwind(AssertUnwindSafe(|| {
        reader.try_consume(|bytes| {
            assert_eq!(bytes, &[0x83; 57]);
            panic!("retry a borrowed frame");
        })
    }));
    assert!(read_panic.is_err());
    assert!(reader.try_consume(|bytes| assert_eq!(bytes, &[0x83; 57])));
    assert!(!reader.try_consume(|_| panic!("delivered aborted frame")));
    assert!(writer.try_write(&[0x49; 61]));
    assert!(writer.try_write(&[0xac; 61]));
    assert!(reader.try_consume(|bytes| {
        assert!(!writer.try_write_with(61, |_| panic!("reused a borrowed segment")));
        assert_eq!(bytes, &[0x49; 61]);
    }));
    // Reclamation waits for the reader's next call to cross the seal.
    assert!(!writer.try_write_with(61, |_| panic!("reused before release")));
    assert!(reader.try_consume(|bytes| assert_eq!(bytes, &[0xac; 61])));
    assert!(writer.try_write(&[0xdb; 61]));
    assert!(reader.try_consume(|bytes| assert_eq!(bytes, &[0xdb; 61])));
}

#[test]
fn computed_addresses_and_cached_addresses_have_the_same_callback_contract() {
    type Banking = RecordBanking<2, 4>;
    type Computed = RecordBankedSpscByteRing<130, 2, Banking>;
    type Cached = CachedRecordBankedSpscByteRing<130, 2, Banking>;
    assert_eq!(Computed::MAX_RECORD_SIZE, 61);
    assert_eq!(Cached::MAX_RECORD_SIZE, 61);
    let (writer, reader): (WriterOf<Computed>, ReaderOf<Computed>) = Computed::create();
    callbacks_and_reclamation(writer, reader);
    let (writer, reader): (WriterOf<Cached>, ReaderOf<Cached>) =
        SpscByteRing::<130, 2, Banking>::create();
    callbacks_and_reclamation(writer, reader);
}

fn burst_reuse<const B: usize, const K: usize>(
    mut writer: Writer<260, 4, 2, B, K>,
    mut reader: Reader<260, 4, 2, B, K>,
) {
    let count = if cfg!(miri) { 170 } else { 16_384 };
    let (mut read, mut written) = (0, 0);
    for burst in 0..count * 2 {
        while written < count
            && writer.try_write_with(SIZES[written % SIZES.len()], |bytes| {
                set_frame(written, bytes)
            })
        {
            written += 1;
        }
        for _ in 0..1 + burst % 9 {
            if read == written {
                break;
            }
            assert!(reader.try_consume(|bytes| check_frame(read, bytes)));
            read += 1;
        }
        if read == count {
            break;
        }
    }
    assert_eq!(read, count);
    assert!(!reader.try_consume(|_| panic!("stale frame after draining")));
}

#[test]
fn variable_bursts_survive_bank_reuse_and_odd_sized_segments() {
    let (writer, reader) = RecordBankedSpscByteRing::<260, 4, RecordBanking<2, 4>>::create();
    burst_reuse(writer, reader);
    let (writer, reader) = CachedRecordBankedSpscByteRing::<260, 4, RecordBanking<2, 4>>::create();
    burst_reuse(writer, reader);
    let (writer, reader) = CachedRecordBankedSpscByteRing::<260, 4, RecordBanking<2, 1>>::create();
    burst_reuse(writer, reader);
}

fn transfer<const K: usize>(
    mut writer: Writer<260, 4, 8, 8, K>,
    mut reader: Reader<260, 4, 8, 8, K>,
) {
    let count = if cfg!(miri) { 32 } else { 32_768 };
    // Transfer endpoints after both have entered segment one. Each endpoint's
    // cached addresses must follow its position when moved.
    assert!(writer.try_write(&[0xaa; 61]));
    assert!(writer.try_write(&[0x55; 61]));
    assert!(reader.try_consume(|b| assert_eq!(b, &[0xaa; 61])));
    assert!(reader.try_consume(|b| assert_eq!(b, &[0x55; 61])));

    let cancelled = AtomicBool::new(false);
    thread::scope(|scope| {
        let cancelled = &cancelled;
        let producer = scope.spawn(move || {
            let worker = Worker::new("writer", cancelled);
            for n in 0..count {
                while !writer.try_write_with(SIZES[n % SIZES.len()], |bytes| set_frame(n, bytes)) {
                    if !worker.retry(n) {
                        return;
                    }
                }
            }
        });
        let worker = Worker::new("reader", cancelled);
        'records: for n in 0..count {
            while !reader.try_consume(|bytes| check_frame(n, bytes)) {
                if !worker.retry(n) {
                    break 'records;
                }
            }
        }
        support::join(producer);
    });
}

#[test]
fn moved_endpoints_deliver_every_record_across_threads() {
    let (writer, reader) = RecordBankedSpscByteRing::<260, 4>::create();
    transfer(writer, reader);
    type Cached = CachedRecordBankedSpscByteRing<260, 4>;
    let (writer, reader): (WriterOf<Cached>, ReaderOf<Cached>) = SpscByteRing::<260, 4>::create();
    transfer(writer, reader);
}
