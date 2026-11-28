module Word = Stdlib_upstream_compatible.Int64_u
open Payloads

let check location condition =
  if not condition then failwith ("inline queue test failed at " ^ location)

let allocated_bytes (f @ local) =
  let before = int_of_float (Gc.allocated_bytes ()) in
  f ();
  int_of_float (Gc.allocated_bytes ()) - before

let check_counter () =
  let sink = Array.make 1024 None in
  let bytes = allocated_bytes (fun () ->
    for i = 0 to Array.length sink - 1 do sink.(i) <- Some i done)
  in
  ignore (Sys.opaque_identity sink);
  check __LOC__ (bytes >= Array.length sink * 2 * (Sys.word_size / 8))

let expect_no_allocation (f @ local) =
  (* Reading the allocation counters can itself allocate. Calibrate that
     constant cost outside each loop in the same native executable. *)
  let baseline = allocated_bytes (fun () -> ()) in
  let extra = allocated_bytes f - baseline in
  if extra <> 0 then failwith (Printf.sprintf "inline queue loop allocated %d bytes" extra)

let check_boundaries capacity (write @ local) (read @ local) =
  let repeated_failure (f @ local) =
    (expect_no_allocation (fun () ->
      for _ = 1 to 4096 do check __LOC__ (not (f ())) done)) [@nontail]
  in
  repeated_failure read;
  for _ = 1 to capacity do check __LOC__ (write ()) done;
  repeated_failure write;
  for _ = 1 to capacity do check __LOC__ (read ()) done

let descriptor n =
  let sequence = Word.of_int n in
  #{ sequence; complement = Word.lognot sequence }

let check_descriptor n d =
  check __LOC__ (Word.equal d.#sequence (Word.of_int n));
  check __LOC__ (Word.equal d.#complement (Word.lognot d.#sequence))

let check_message n m =
  check __LOC__ (m.#number = n && int_of_string m.#payload = n)

let spsc_allocations () =
  let module S = Raw_messages.Spsc in
  let queue = S.create ~capacity:32 ~initial:(descriptor 0) () in
  let writer = Option.get (S.claim_writer queue) in
  let reader = Option.get (S.claim_reader queue) in
  check_boundaries 32
    (fun () -> S.try_write writer (descriptor 42))
    (fun () -> S.try_consume reader (check_descriptor 42));
  expect_no_allocation (fun () ->
    for i = 1 to 16_384 do
      check __LOC__ (S.try_write writer (descriptor i));
      check __LOC__ (S.try_consume reader (fun item -> check_descriptor i item))
    done)

let broadcast_allocations () =
  let module B = Raw_messages.Spmc in
  let queue = B.create ~capacity:32 ~initial:(descriptor 0) () in
  let writer = Option.get (B.claim_writer queue) in
  check __LOC__ (B.try_with_reader queue (fun reader ->
    check_boundaries 32
      (fun () -> B.try_write writer (descriptor 42))
      (fun () -> B.try_consume reader (check_descriptor 42));
    (expect_no_allocation (fun () ->
      for i = 1 to 16_384 do
        check __LOC__ (B.try_write writer (descriptor i));
        check __LOC__ (B.try_consume reader (fun item -> check_descriptor i item))
      done)) [@nontail]))

exception Callback_raised

let nested_broadcast_read () =
  let module B = Raw_messages.Spmc in
  let queue = B.create ~capacity:4 ~reclamation_segments:2 ~initial:(descriptor (-1)) () in
  let writer = Option.get (B.claim_writer queue) in
  check __LOC__ (B.try_with_reader queue (fun reader ->
    for n = 0 to 3 do check __LOC__ (B.try_write writer (descriptor n)) done;
    check __LOC__ (not (B.try_write writer (descriptor 4)));
    check __LOC__ (B.try_consume reader (fun first ->
      (* A nested consume may hand off the pin and allow the writer to reuse
         the original slot. The outer callback must already own both words. *)
      for n = 1 to 2 do
        check __LOC__ (B.try_consume reader (fun item -> check_descriptor n item))
      done;
      check __LOC__ (B.try_write writer (descriptor 4));
      check_descriptor 0 first));
    begin match B.try_consume reader (fun item -> check_descriptor 3 item; raise Callback_raised) with
    | exception Callback_raised -> ()
    | _ -> failwith "callback did not raise"
    end;
    check __LOC__ (B.try_consume reader (fun item -> check_descriptor 4 item));
    check __LOC__ (not (B.try_consume reader (fun _ -> failwith "callback on empty queue")))))

let spsc_gc () =
  let module S = Managed_messages.Spsc in
  let queue = S.create ~capacity:16 ~initial:#{ payload = ""; number = -1 } () in
  let writer = Option.get (S.claim_writer queue) in
  let reader = Option.get (S.claim_reader queue) in
  let weak = Weak.create 16 in
  Gc.full_major ();
  (* Queue storage is old. Each freshly allocated string below is reachable
     only from its inline slot once the writer has returned. *)
  for i = 0 to 15 do
    let payload = string_of_int i in
    Weak.set weak i (Some payload);
    check __LOC__ (S.try_write writer #{ payload; number = i })
  done;
  check __LOC__ (not (S.try_write writer #{ payload = "extra"; number = 16 }));
  Gc.minor ();
  Gc.full_major ();
  for i = 0 to 15 do
    check __LOC__ (Weak.check weak i);
    check __LOC__ (S.try_consume reader (fun item -> check_message i item))
  done;
  check __LOC__ (not (S.try_consume reader (fun _ -> failwith "callback on empty queue")));
  let strings = [| "first"; "second" |] in
  expect_no_allocation (fun () ->
    for number = 0 to 16_383 do
      let payload = strings.(number land 1) in
      check __LOC__ (S.try_write writer #{ payload; number });
      check __LOC__ (S.try_consume reader (fun m ->
        check __LOC__ (m.#number = number && m.#payload == payload)))
    done)

let broadcast_parallel () =
  let module B = Managed_messages.Spmc in
  let queue = B.create ~capacity:32 ~initial:#{ payload = ""; number = -1 } () in
  let writer = Option.get (B.claim_writer queue) in
  let ready = Atomic.make 0 in
  let total = 16_384 in
  let subscribe () =
    Test_domain.spawn (fun () ->
      while not (B.try_with_reader queue (fun reader ->
        Atomic.incr ready;
        for n = 0 to total - 1 do
          while not (B.try_consume reader (fun item -> check_message n item)) do
            Domain.cpu_relax ()
          done
        done)) do Domain.cpu_relax () done)
  in
  let first = subscribe () and second = subscribe () in
  while Atomic.get ready <> 2 do Domain.cpu_relax () done;
  for n = 0 to total - 1 do
    let item = #{ payload = string_of_int n; number = n } in
    while not (B.try_write writer item) do Domain.cpu_relax () done;
    if n land 63 = 0 then Gc.minor ()
  done;
  Domain.join first;
  Domain.join second

let spsc_parallel () =
  let module S = Raw_messages.Spsc in
  let queue = S.create ~capacity:32 ~initial:(descriptor 0) () in
  let total = 16_384 in
  let consumer = Test_domain.spawn (fun () ->
    let reader = Option.get (S.claim_reader queue) in
    for n = 0 to total - 1 do
      while not (S.try_consume reader (fun item -> check_descriptor n item)) do
        Domain.cpu_relax ()
      done
    done)
  in
  let writer = Option.get (S.claim_writer queue) in
  for n = 0 to total - 1 do
    let item = descriptor n in
    while not (S.try_write writer item) do Domain.cpu_relax () done
  done;
  Domain.join consumer

let broadcast_managed_allocations () =
  let module B = Managed_messages.Spmc in
  let queue = B.create ~capacity:32 ~initial:#{ payload = ""; number = -1 } () in
  let writer = Option.get (B.claim_writer queue) in
  let strings = [| "first"; "second" |] in
  check __LOC__ (B.try_with_reader queue (fun reader ->
    (expect_no_allocation (fun () ->
      for number = 0 to 16_383 do
        let payload = strings.(number land 1) in
        check __LOC__ (B.try_write writer #{ payload; number });
        check __LOC__ (B.try_consume reader (fun m ->
          check __LOC__ (m.#number = number && m.#payload == payload)))
      done)) [@nontail]))

let () =
  ignore (Unix.alarm 45);
  check_counter ();
  spsc_allocations ();
  broadcast_allocations ();
  broadcast_managed_allocations ();
  nested_broadcast_read ();
  spsc_gc ();
  spsc_parallel ();
  broadcast_parallel ();
  ignore (Unix.alarm 0)
