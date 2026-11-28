module Broadcast = Bring.Spmc_broadcast_queue

let capacity = 16

let rec next (reader @ local) =
  match Broadcast.try_read reader with
  | This sequence -> sequence
  | Null -> Domain.cpu_relax (); next reader

let () =
  ignore (Unix.alarm 45);
  let queue =
    Broadcast.create ~capacity ~reclamation_segments:4 ~publication_block:2 ~initial:(-1) ()
  in
  (* Bound the actual tail between an announced write and a returned write.
     Both markers are exclusive positions, like the queue's own tail. *)
  let started = Atomic.make 0 and completed = Atomic.make 0 in
  let stop = Atomic.make false in
  let producer = Test_domain.spawn (fun () ->
    let writer = Option.get (Broadcast.claim_writer queue) in
    let sequence = ref 0 in
    while not (Atomic.get stop) do
      let next = !sequence + 1 in
      Atomic.set started next;
      if Broadcast.try_write writer !sequence then begin
        Atomic.set completed next;
        sequence := next
      end else Domain.cpu_relax ()
    done)
  in
  Fun.protect ~finally:(fun () -> Atomic.set stop true; Domain.join producer) (fun () ->
    for _round = 1 to 128 do
      (* With no subscriber, the writer can reclaim every physical slot. *)
      let after_lap = Atomic.get completed + capacity in
      while Atomic.get completed < after_lap do Domain.cpu_relax () done;
      let try_subscribe () =
        let lower = Atomic.get completed in
        Broadcast.try_with_reader queue (fun reader ->
          let upper = Atomic.get started in
          let first = next reader in
          if first < lower || first > upper then
            failwith (Printf.sprintf "first sequence %d outside registration bounds [%d, %d]"
                        first lower upper);
          for offset = 1 to capacity do
            let actual = next reader in
            if actual <> first + offset then
              failwith (Printf.sprintf "expected sequence %d after joining, received %d"
                          (first + offset) actual)
          done)
      in
      while not (try_subscribe ()) do Domain.cpu_relax () done
    done);
  ignore (Unix.alarm 0)
