use bring::spsc_queue::SpscQueue;

#[test]
fn derived_constants_are_computed_from_const_generics() {
    type Queue = SpscQueue<u64, 16_384, 4>;

    assert_eq!(Queue::MASK, 16_383);
    assert_eq!(Queue::READER_SEGMENT_SIZE, 4_096);
    assert_eq!(Queue::READER_SEGMENT_MASK, 3);
    assert_eq!(Queue::READER_SEGMENT_SHIFT, 12);
    assert_eq!(Queue::WRITE_BLOCK_SIZE_VALUE, 64);
    assert_eq!(Queue::WRITE_BLOCK_MASK, 63);
    Queue::validate_parameters();
}

#[cfg(not(feature = "loom"))]
#[test]
fn endpoints_transfer_values_in_order() {
    let endpoints = SpscQueue::<usize, 4, 2>::create_endpoints();
    let mut writer = endpoints.writer;
    let mut reader = endpoints.reader;

    assert!(writer.try_write(7));
    assert!(writer.try_write(11));

    assert_eq!(reader.poll(), Some(7));
    assert_eq!(reader.poll(), Some(11));
    assert_eq!(reader.poll(), None);
}

#[cfg(not(feature = "loom"))]
#[test]
fn writer_first_creation_preserves_a_full_initial_ring() {
    let instance = SpscQueue::<usize, 4, 2>::create();
    let mut writer = instance.writer;

    assert!(writer.try_write(0));
    assert!(writer.try_write(1));
    assert!(writer.try_write(2));
    assert!(writer.try_write(3));
    assert!(!writer.try_write(4));

    // SAFETY: this is the first and only reader created for the queue.
    let mut reader = unsafe { instance.queue.get_reader() };

    assert_eq!(reader.poll(), Some(0));
    assert_eq!(reader.poll(), Some(1));
    assert_eq!(reader.poll(), Some(2));
    assert_eq!(reader.poll(), Some(3));
    assert_eq!(reader.poll(), None);
}

#[cfg(not(feature = "loom"))]
#[test]
fn read_view_releases_segment_on_next_poll_after_boundary() {
    let endpoints = SpscQueue::<usize, 4, 2>::create_endpoints();
    let mut writer = endpoints.writer;
    let mut reader = endpoints.reader;

    assert!(writer.try_write(0));
    assert!(writer.try_write(1));
    assert!(writer.try_write(2));
    assert!(writer.try_write(3));
    assert!(!writer.try_write(4));

    let first = reader.poll_view().unwrap();
    assert_eq!(*first, 0);
    assert!(!writer.try_write(4));
    drop(first);
    assert!(!writer.try_write(4));

    let second = reader.poll_view().unwrap();
    assert_eq!(*second, 1);
    assert!(!writer.try_write(4));
    drop(second);

    // The second poll advanced the reader to the segment boundary, but the
    // segment is released only when the next poll performs the transition.
    assert!(!writer.try_write(4));
    let third = reader.poll_view().unwrap();
    assert_eq!(*third, 2);
    assert!(writer.try_write(4));
}

#[cfg(not(feature = "loom"))]
#[test]
fn try_allocate_publishes_only_after_initialization() {
    let endpoints = SpscQueue::<usize, 4, 2>::create_endpoints();
    let mut writer = endpoints.writer;
    let mut reader = endpoints.reader;

    drop(writer.try_allocate().unwrap());
    assert!(reader.poll_view().is_none());

    writer.try_allocate().unwrap().write(17);

    let value = reader.poll_view().unwrap();
    assert_eq!(*value, 17);
}

#[cfg(not(feature = "loom"))]
#[test]
fn try_allocate_can_initialize_slot_directly() {
    let endpoints = SpscQueue::<usize, 4, 2>::create_endpoints();
    let mut writer = endpoints.writer;
    let mut reader = endpoints.reader;

    let mut slot = writer.try_allocate().unwrap();
    // SAFETY: the slot is initialized exactly once before commit.
    unsafe {
        slot.as_uninit_mut().write(29);
        slot.commit_initialized();
    }

    let value = reader.poll_view().unwrap();
    assert_eq!(*value, 29);
}
