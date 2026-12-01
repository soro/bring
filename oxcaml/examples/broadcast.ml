module B = Bring.Spmc_broadcast_queue

let () =
  let count = 256 in
  let queue = B.create ~capacity:16 ~initial:0 () in
  let subscribed = Atomic.make false in
  let failed = Atomic.make false in
  let publish () =
    let writer = Option.get (B.claim_writer queue) in
    (* A late subscriber would miss the beginning of the sequence. *)
    while not (Atomic.get subscribed) do Domain.cpu_relax () done;
    for sequence = 1 to count do
      while not (B.try_write writer sequence) do Domain.cpu_relax () done
    done
  in
  let publisher = Domain.Safe.spawn (fun () ->
    try publish () with exn ->
      Atomic.set failed true;
      raise exn)
  in
  let rec next (reader @ local) =
    match B.try_read reader with
    | This value -> value
    | Null ->
      (* Joining a failed publisher re-raises its exception in this domain. *)
      if Atomic.get failed then Domain.join publisher;
      Domain.cpu_relax ();
      next reader
  in
  let ordered = ref true in
  let consume (reader @ local) =
    Atomic.set subscribed true;
    for expected = 1 to count do
      if next reader <> expected then ordered := false
    done
  in
  while not (B.try_with_reader queue consume) do Domain.cpu_relax () done;
  Domain.join publisher;
  if not !ordered then failwith "subscriber received records out of order"
