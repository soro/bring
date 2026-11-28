module Spsc = Bring.Spsc_queue
module Broadcast = Bring.Spmc_broadcast_queue

type record = { sequence : int; complement : int }

let check location condition =
  if not condition then failwith ("queue test failed at " ^ location)

let record sequence = { sequence; complement = lnot sequence }

let check_record expected { sequence; complement } =
  if sequence <> expected || complement <> lnot expected then
    failwith (Printf.sprintf "expected (%d, %d), received (%d, %d)"
                expected (lnot expected) sequence complement)

let expect_empty = function
  | Null -> ()
  | This _ -> failwith "expected an empty queue"

let expect_value expected = function
  | Null -> failwith (Printf.sprintf "empty queue when expecting %d" expected)
  | This actual ->
    if actual <> expected then
      failwith (Printf.sprintf "expected %d, received %d" expected actual)

let expect_invalid f =
  match f () with
  | exception Invalid_argument _ -> ()
  | _ -> failwith "invalid queue geometry accepted"

module Spsc_tests = struct
  let capacity = 32

  let create initial =
    Spsc.create ~capacity ~reclamation_segments:4 ~publication_block:2 ~initial ()

  let geometry () =
    expect_invalid (fun () -> Spsc.create ~capacity:30 ~initial:0 ());
    expect_invalid (fun () -> Spsc.create ~capacity ~reclamation_segments:3 ~initial:0 ());
    expect_invalid (fun () -> Spsc.create ~capacity ~publication_block:0 ~initial:0 ())

  let fill_and_drain () =
    let queue = create (-1) in
    let writer = Option.get (Spsc.claim_writer queue) in
    let reader = Option.get (Spsc.claim_reader queue) in
    check __LOC__ (Option.is_none (Spsc.claim_writer queue));
    check __LOC__ (Option.is_none (Spsc.claim_reader queue));
    expect_empty (Spsc.try_read reader);
    for lap = 0 to 15 do
      let first = lap * capacity in
      for i = first to first + capacity - 1 do
        check __LOC__ (Spsc.try_write writer i)
      done;
      check __LOC__ (not (Spsc.try_write writer (-1)));
      for i = first to first + capacity - 1 do
        expect_value i (Spsc.try_read reader)
      done;
      Spsc.release reader;
      expect_empty (Spsc.try_read reader)
    done

  let segment_reclamation () =
    let queue = create (-1) in
    let writer = Option.get (Spsc.claim_writer queue) in
    let reader = Option.get (Spsc.claim_reader queue) in
    for i = 0 to capacity - 1 do check __LOC__ (Spsc.try_write writer i) done;
    let segment_size = capacity / 4 in
    for i = 0 to segment_size - 2 do expect_value i (Spsc.try_read reader) done;
    Spsc.release reader;
    check __LOC__ (not (Spsc.try_write writer capacity));
    expect_value (segment_size - 1) (Spsc.try_read reader);
    check __LOC__ (not (Spsc.try_write writer capacity));
    Spsc.release reader;
    for i = capacity to capacity + segment_size - 1 do check __LOC__ (Spsc.try_write writer i) done;
    check __LOC__ (not (Spsc.try_write writer (-1)))

  let float_slots () =
    let queue = create 0.0 in
    let writer = Option.get (Spsc.claim_writer queue) in
    let reader = Option.get (Spsc.claim_reader queue) in
    for i = 0 to capacity * 8 - 1 do
      let expected = float_of_int i +. 0.5 in
      check __LOC__ (Spsc.try_write writer expected);
      match Spsc.try_read reader with
      | This actual -> check __LOC__ (actual = expected)
      | Null -> failwith "unpublished float"
    done

  let parallel () =
    let queue = create (record (-1)) in
    let total = 16_384 in
    let consumer = Test_domain.spawn (fun () ->
      let reader = Option.get (Spsc.claim_reader queue) in
      let rec next () =
        match Spsc.try_read reader with
        | This record -> record
        | Null -> Domain.cpu_relax (); next ()
      in
      for expected = 0 to total - 1 do
        check_record expected (next ())
      done)
    in
    let writer = Option.get (Spsc.claim_writer queue) in
    for i = 0 to total - 1 do
      let item = record i in
      while not (Spsc.try_write writer item) do Domain.cpu_relax () done
    done;
    Domain.join consumer
end

let broadcast initial =
  Broadcast.create ~capacity:16 ~reclamation_segments:4 ~publication_block:2 ~initial ()

let broadcast_geometry () =
  expect_invalid (fun () -> Broadcast.create ~capacity:0 ~initial:0 ());
  expect_invalid (fun () -> Broadcast.create ~capacity:16 ~reclamation_segments:1 ~initial:0 ());
  expect_invalid (fun () -> Broadcast.create ~capacity:16 ~publication_block:3 ~initial:0 ())

let broadcast_tail () =
  let queue = broadcast (-1) in
  let writer = Option.get (Broadcast.claim_writer queue) in
  check __LOC__ (Option.is_none (Broadcast.claim_writer queue));
  (* Join once at every slot, including an exact segment boundary after reuse. *)
  for value = 0 to 255 do
    check __LOC__ (Broadcast.try_with_reader queue (fun reader ->
      expect_empty (Broadcast.try_read reader);
      check __LOC__ (Broadcast.try_write writer value);
      expect_value value (Broadcast.try_read reader);
      expect_empty (Broadcast.try_read reader)))
  done

exception Reader_stopped

let broadcast_slow_reader () =
  let queue = broadcast (-1) in
  let writer = Option.get (Broadcast.claim_writer queue) in
  begin match Broadcast.try_with_reader queue (fun slow ->
    check __LOC__ (Broadcast.try_with_reader queue (fun fast ->
      for i = 0 to 15 do
        check __LOC__ (Broadcast.try_write writer i);
        expect_value i (Broadcast.try_read fast)
      done));
    check __LOC__ (not (Broadcast.try_write writer 16));
    for i = 0 to 3 do expect_value i (Broadcast.try_read slow) done;
    (* The old segment stays pinned until the reader enters the next one. *)
    check __LOC__ (not (Broadcast.try_write writer 16));
    raise Reader_stopped) with
  | exception Reader_stopped -> ()
  | _ -> failwith "expected exception from registered reader"
  end;
  for i = 16 to 63 do check __LOC__ (Broadcast.try_write writer i) done

let rec next_broadcast (reader @ local) =
  match Broadcast.try_read reader with
  | This record -> record
  | Null -> Domain.cpu_relax (); next_broadcast reader

let broadcast_parallel () =
  let queue = broadcast (record (-1)) in
  let ready = Atomic.make false and subscribed_round = Atomic.make (-1) in
  let rounds = 64 and per_round = 64 in
  let total = rounds * per_round in
  let steady = Test_domain.spawn (fun () ->
    check __LOC__ (Broadcast.try_with_reader queue (fun reader ->
      Atomic.set ready true;
      for i = 0 to total - 1 do
        check_record i (next_broadcast reader)
      done)))
  in
  let late = Test_domain.spawn (fun () ->
    while not (Atomic.get ready) do Domain.cpu_relax () done;
    let previous = ref (-1) in
    for round = 0 to rounds - 1 do
      while not (Broadcast.try_with_reader queue (fun reader ->
        Atomic.set subscribed_round round;
        for index = 0 to 3 do
          let ({ sequence; _ } as item) = next_broadcast reader in
          check __LOC__ (sequence >= 0 && sequence < total);
          if index = 0 then check __LOC__ (sequence > !previous)
          else check __LOC__ (sequence = !previous + 1);
          check_record sequence item;
          previous := sequence
        done)) do
        Domain.cpu_relax ()
      done
    done)
  in
  let writer = Option.get (Broadcast.claim_writer queue) in
  while not (Atomic.get ready) do Domain.cpu_relax () done;
  for round = 0 to rounds - 1 do
    for offset = 0 to per_round - 1 do
      (* Leave four future records for each late subscriber, regardless of scheduling. *)
      if offset = per_round - 4 then
        while Atomic.get subscribed_round < round do Domain.cpu_relax () done;
      let sequence = round * per_round + offset in
      let item = record sequence in
      while not (Broadcast.try_write writer item) do Domain.cpu_relax () done
    done
  done;
  Domain.join steady;
  Domain.join late

let run name test =
  Printf.printf "%s\n%!" name;
  ignore (Unix.alarm 45);
  test ();
  ignore (Unix.alarm 0)

let () =
  run "two-tier SPSC geometry" Spsc_tests.geometry;
  run "two-tier SPSC fill and drain" Spsc_tests.fill_and_drain;
  run "two-tier SPSC reclamation" Spsc_tests.segment_reclamation;
  run "two-tier SPSC float slots" Spsc_tests.float_slots;
  run "two-tier SPSC cross-domain FIFO" Spsc_tests.parallel;
  run "broadcast geometry" broadcast_geometry;
  run "broadcast tail registration" broadcast_tail;
  run "broadcast slow reader and exceptional cleanup" broadcast_slow_reader;
  run "broadcast steady reader and concurrent registrations" broadcast_parallel
