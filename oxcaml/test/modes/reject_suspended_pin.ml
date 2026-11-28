type _ Effect.t += Suspend : unit Effect.t

let suspend queue =
  Effect.Deep.Safe.try_with
    (fun outer () ->
      (Bring.Spmc_broadcast_queue.try_with_reader queue
         (fun _ -> Effect.Safe.perform outer Suspend)) [@nontail])
    () { effc = fun _ -> None }
