module Q = Bring.Spmc_broadcast_queue

let retain queue =
  let saved = ref None in
  ignore (Q.try_with_reader queue (fun reader -> saved := Some reader));
  !saved
