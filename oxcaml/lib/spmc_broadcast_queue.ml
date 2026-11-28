type segment = {
  pins : int Atomic.t;
  begin_pos : int Atomic.t;
}

type ('storage : value mod portable contended) state = {
  slots : 'storage;
  tail : int Atomic.t;
  block_end : int Atomic.t;
  segments : segment iarray;
  registrations : int Atomic.t;
  writer_claimed : bool Atomic.t;
  capacity_mask : int;
  segment_mask : int;
  segment_size : int;
  segment_shift : int;
  block_mask : int;
}

type ('storage : value mod portable contended) producer = {
  queue : 'storage state @@ global;
  mutable pos : int;
  mutable segment_end : int;
}

type ('storage : value mod portable contended) subscriber = {
  queue : 'storage state @@ global;
  mutable pos : int;
  mutable segment_end : int;
  mutable published : int;
  mutable limit : int;
}

type 'a t = 'a Slots.t state
type 'a writer = 'a Slots.t producer
type 'a reader = 'a Slots.t subscriber

(* The sign bit closes admission to new subscribers. The remaining bits
   count subscriptions and transfers that already hold a protecting pin. *)
let closed = min_int
let is_power_of_two n = n > 0 && n land (n - 1) = 0

let create_state ?reclamation_segments ?publication_block ~capacity make_slots =
  if capacity < 2 || capacity > Sys.max_array_length || not (is_power_of_two capacity)
  then invalid_arg "Spmc_broadcast_queue.create: capacity";
  let segment_count = Option.value reclamation_segments ~default:(min 4 capacity) in
  if segment_count < 2 || segment_count > capacity || not (is_power_of_two segment_count)
  then invalid_arg "Spmc_broadcast_queue.create: reclamation_segments";
  let segment_size = capacity / segment_count in
  let block = Option.value publication_block ~default:(min 8 segment_size) in
  if block > segment_size || not (is_power_of_two block)
  then invalid_arg "Spmc_broadcast_queue.create: publication_block";
  let rec log2 n = if n = 1 then 0 else 1 + log2 (n lsr 1) in
  { slots = make_slots capacity;
    tail = Atomic.make_contended 0;
    block_end = Atomic.make_contended 0;
    segments = Iarray.init segment_count (fun i ->
      { pins = Atomic.make_contended (if i = 0 then 0 else closed);
        begin_pos = Atomic.make 0 });
    registrations = Atomic.make 0;
    writer_claimed = Atomic.make false;
    capacity_mask = capacity - 1;
    segment_mask = segment_count - 1;
    segment_size;
    segment_shift = log2 segment_size;
    block_mask = block - 1 }

let create ?reclamation_segments ?publication_block ~capacity ~initial () =
  create_state ?reclamation_segments ?publication_block ~capacity
    (fun capacity -> Slots.create capacity initial)

let claim_writer queue =
  let endpoint = Some { queue; pos = 0; segment_end = queue.segment_size } in
  if Atomic.compare_and_set queue.writer_claimed false true then endpoint else None

let[@inline] segment_index q pos = (pos lsr q.segment_shift) land q.segment_mask
let[@inline] segment q i = Iarray.unsafe_get q.segments i

let open_next_segment (w : _ producer @ local) =
  let q = w.queue in
  let next = segment_index q w.pos in
  let dest = segment q next in
  if Atomic.get dest.pins <> closed then false
  else begin
    let prev = segment q ((next - 1) land q.segment_mask) in
    Atomic.logor prev.pins closed;
    Atomic.set dest.begin_pos w.pos;
    Atomic.set dest.pins 0;
    w.segment_end <- w.segment_end + q.segment_size;
    true
  end

let[@inline always] try_write_slot (w : _ producer @ local) (fill @ local) =
  if w.pos <> w.segment_end || open_next_segment w then begin
    let q = w.queue in
    fill q.slots (w.pos land q.capacity_mask);
    let next = w.pos + 1 in
    w.pos <- next;
    Atomic.set q.tail next;
    if next land q.block_mask = 0 then Atomic.set q.block_end next;
    true
  end else false

let try_write (w : _ producer @ local) value =
  try_write_slot w (fun slots i -> Slots.unsafe_set slots i value)

let transfer_pin q ~from ~into =
  (* A pin on the predecessor and an acquired publication protect [into].
     Hold both pins briefly so the writer can never lap this subscriber. *)
  Atomic.incr (segment q into).pins;
  Atomic.decr (segment q from).pins

let try_register (r : _ subscriber @ local) =
  let q = r.queue in
  let rec scan i =
    if i > q.segment_mask then false
    else begin
      let s = segment q i in
      let n = Atomic.get s.pins in
      if n < 0 || not (Atomic.compare_and_set s.pins n (n + 1)) then scan (i + 1)
      else begin
        (* A stale CAS may have succeeded in a new lap. Read the generation
           and live tail only after acquiring the pin. *)
        let first = Atomic.get s.begin_pos in
        let tail = Atomic.get q.tail in
        let segment_end =
          if tail = first then first + q.segment_size
          else begin
            let last = tail - 1 in
            let target = segment_index q last in
            if target <> i then transfer_pin q ~from:i ~into:target;
            (last lor (q.segment_size - 1)) + 1
          end
        in
        r.pos <- tail;
        r.published <- tail;
        r.limit <- tail;
        r.segment_end <- segment_end;
        true
      end
    end
  in
  (* This cold count includes in-flight registrations. It keeps the low
     bits of every pin count representable, including during a handoff. *)
  let n = Atomic.get q.registrations in
  if n = max_int || not (Atomic.compare_and_set q.registrations n (n + 1))
  then false
  else if scan 0 then true
  else begin Atomic.decr q.registrations; false end

let try_with_reader queue (f @ local once unyielding) =
  let local_ r = { queue; pos = 0; segment_end = 0; published = 0; limit = 0 } in
  if not (try_register r) then false
  else begin
    Fun.protect (fun () -> f r) ~finally:(fun () ->
      Atomic.decr (segment queue (segment_index queue (r.segment_end - 1))).pins;
      Atomic.decr queue.registrations);
    true
  end

let[@inline] observe (r : _ subscriber @ local) cursor =
  (* Positions are modular machine integers. Valid forward differences lie
     in [1, capacity], including when the cursors cross [max_int]. Subtract
     one so a valid distance fits exactly in the power-of-two slot mask. *)
  let published = Atomic.get cursor in
  let distance_minus_one = published - r.pos - 1 in
  if distance_minus_one land r.queue.capacity_mask <> distance_minus_one then false
  else begin r.published <- published; true end

let refill (r : _ subscriber @ local) =
  let q = r.queue in
  if r.pos = r.published && not (observe r q.block_end || observe r q.tail) then false
  else begin
    if r.pos = r.segment_end then begin
      (* Don't enter an unwritten segment while caught up. The writer
         needs that segment to be closed and empty before opening it. *)
      transfer_pin q ~from:(segment_index q (r.pos - 1)) ~into:(segment_index q r.pos);
      r.segment_end <- r.segment_end + q.segment_size
    end;
    r.limit <- r.pos + min (r.published - r.pos) (r.segment_end - r.pos);
    true
  end

let[@inline always] readable (r : _ subscriber @ local) =
  r.pos <> r.limit || refill r

(* The pin stays put until the next read attempt or the subscriber leaves. *)
let[@inline always] take_index (r : _ subscriber @ local) =
  if readable r then begin
    let i = r.pos land r.queue.capacity_mask in
    r.pos <- r.pos + 1;
    i
  end else -1

let try_read (r : _ subscriber @ local) =
  if readable r then begin
    let value = Slots.unsafe_get r.queue.slots (r.pos land r.queue.capacity_mask) in
    r.pos <- r.pos + 1;
    This value
  end else Null

module For_generated = struct
  type 's t = 's state
  type 's writer = 's producer
  type 's reader = 's subscriber

  let create ?reclamation_segments ?publication_block ~capacity ~make_slots () =
    create_state ?reclamation_segments ?publication_block ~capacity make_slots

  let claim_writer = claim_writer
  let try_with_reader = try_with_reader
  let try_write_slot = try_write_slot
  let take_index = take_index
  let[@inline always] reader_slots (reader : _ subscriber @ local) = reader.queue.slots
end
