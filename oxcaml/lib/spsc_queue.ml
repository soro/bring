(* The slots determine how a payload is represented; both APIs below use
   the same cursors, two-tier publication, and segment reclamation. *)
module Core = struct
  type ('slots : value mod portable contended) t = {
    slots : 'slots;
    capacity : int;
    mask : int;
    segment_size : int;
    block_mask : int;
    exact : int Atomic.t;
    completed : int Atomic.t;
    reclaimed : int Atomic.t;
    writer_claimed : bool Atomic.t;
    reader_claimed : bool Atomic.t;
  }

  type 'slots writer = {
    queue : 'slots t @@ global;
    mutable pos : int;
    mutable limit : int;
  }

  type 'slots reader = {
    queue : 'slots t @@ global;
    mutable pos : int;
    mutable published : int;
    mutable limit : int;
    mutable segment_end : int;
  }

  let power_of_two n = n > 0 && n land (n - 1) = 0

  let create ?reclamation_segments ?publication_block ~capacity make_slots =
    if not (power_of_two capacity) || capacity < 2 || capacity > Sys.max_array_length then
      invalid_arg "Spsc_queue: capacity must be a valid power-of-two array size of at least two";
    let segments = Option.value reclamation_segments ~default:(min 4 capacity) in
    if not (power_of_two segments) || segments < 2 || segments > capacity then
      invalid_arg "Spsc_queue: invalid reclamation segment count";
    let segment_size = capacity / segments in
    let block = Option.value publication_block ~default:(min 64 segment_size) in
    if not (power_of_two block) || block > segment_size then
      invalid_arg "Spsc_queue: publication block must fit in one segment";
    { slots = make_slots capacity; capacity; mask = capacity - 1; segment_size;
      block_mask = block - 1;
      exact = Atomic.make_contended 0; completed = Atomic.make_contended 0;
      reclaimed = Atomic.make_contended 0;
      writer_claimed = Atomic.make false; reader_claimed = Atomic.make false }

  let claim_writer queue =
    let endpoint = Some { queue; pos = 0; limit = queue.capacity } in
    if Atomic.compare_and_set queue.writer_claimed false true then endpoint else None

  let claim_reader queue =
    let endpoint =
      Some { queue; pos = 0; published = 0; limit = 0; segment_end = queue.segment_size }
    in
    if Atomic.compare_and_set queue.reader_claimed false true then endpoint else None

  let refresh_limit (w : _ writer @ local) =
    w.limit <- Atomic.get w.queue.reclaimed + w.queue.capacity;
    w.pos <> w.limit

  let[@inline always] writable (w : _ writer @ local) =
    w.pos <> w.limit || refresh_limit w

  let[@inline always] publish (w : _ writer @ local) =
    let next = w.pos + 1 in
    w.pos <- next;
    Atomic.set w.queue.exact next;
    if next land w.queue.block_mask = 0 then Atomic.set w.queue.completed next

  let release (r : _ reader @ local) =
    if r.pos = r.segment_end then begin
      Atomic.set r.queue.reclaimed r.pos;
      r.segment_end <- r.pos + r.queue.segment_size
    end

  let refill (r : _ reader @ local) =
    release r;
    let q = r.queue in
    let pos = r.pos in
    let[@inline always] observe cursor =
      let published = Atomic.get cursor in
      (* Modular forward distances in [1, capacity] denote valid publications,
         including when the endpoints cross the machine-integer boundary. *)
      let distance = published - pos in
      if distance > 0 && distance <= q.capacity then begin
        r.published <- published;
        true
      end else false
    in
    if pos <> r.published || observe q.completed || observe q.exact then begin
      r.limit <- pos + min (r.published - pos) (r.segment_end - pos);
      true
    end else false

  let[@inline always] readable (r : _ reader @ local) =
    r.pos <> r.limit || refill r
end

module Two_tier = struct
  type 'a t = 'a Slots.t Core.t
  type 'a writer = 'a Slots.t Core.writer
  type 'a reader = 'a Slots.t Core.reader

  let create ?reclamation_segments ?publication_block ~capacity ~initial () =
    Core.create ?reclamation_segments ?publication_block ~capacity
      (fun capacity -> Slots.create capacity initial)

  let claim_writer = Core.claim_writer
  let claim_reader = Core.claim_reader
  let release = Core.release

  let try_write (w : _ writer @ local) value =
    if Core.writable w then begin
      Slots.unsafe_set w.queue.slots (w.pos land w.queue.mask) value;
      Core.publish w;
      true
    end else false

  let try_read (r : _ reader @ local) =
    if Core.readable r then begin
      let value = Slots.unsafe_get r.queue.slots (r.pos land r.queue.mask) in
      r.pos <- r.pos + 1;
      This value
    end else Null
end

include Two_tier

module For_generated = struct
  type 'slots t = 'slots Core.t
  type 'slots writer = 'slots Core.writer
  type 'slots reader = 'slots Core.reader

  let create ?reclamation_segments ?publication_block ~capacity ~make_slots () =
    Core.create ?reclamation_segments ?publication_block ~capacity make_slots

  let claim_writer = Core.claim_writer
  let claim_reader = Core.claim_reader
  let release = Core.release

  let[@inline always] try_write_slot (w : _ writer @ local) (fill @ local) =
    if Core.writable w then begin
      fill w.queue.slots (w.pos land w.queue.mask);
      Core.publish w;
      true
    end else false

  let[@inline always] take_index (r : _ reader @ local) =
    if Core.readable r then begin
      let pos = r.pos in
      r.pos <- pos + 1;
      pos land r.queue.mask
    end else -1

  let[@inline always] reader_slots (r : _ reader @ local) = r.queue.slots
end
