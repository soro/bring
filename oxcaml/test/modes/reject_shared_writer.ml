module Q = Bring.Spsc_queue

let write_in_domain queue =
  let writer = Option.get (Q.claim_writer queue) in
  Domain.Safe.spawn (fun () -> Q.try_write writer 42)
