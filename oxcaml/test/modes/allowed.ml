module S = Bring.Spsc_queue
module B = Bring.Spmc_broadcast_queue

let write_in_domain queue =
  Domain.Safe.spawn (fun () ->
    let writer = Option.get (S.claim_writer queue) in
    S.try_write writer 42)

let read_scoped queue =
  B.try_with_reader queue (fun reader -> ignore (B.try_read reader))
