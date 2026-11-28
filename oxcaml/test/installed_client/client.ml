open Payloads

let check ok = if not ok then failwith "installed queue check failed"

let check_value = function
  | This 42 -> ()
  | _ -> failwith "expected the published integer"

let ordinary_values () =
  let module S = Bring.Spsc_queue in
  let queue = S.create ~capacity:4 ~initial:0 () in
  let writer = Option.get (S.claim_writer queue) in
  let reader = Option.get (S.claim_reader queue) in
  check (S.try_write writer 42);
  check_value (S.try_read reader);
  let module B = Bring.Spmc_broadcast_queue in
  let queue = B.create ~capacity:4 ~initial:0 () in
  let writer = Option.get (B.claim_writer queue) in
  check (B.try_with_reader queue (fun reader ->
    check (B.try_write writer 42);
    check_value (B.try_read reader)))

let inline_records () =
  let message = #{ text = "data"; sequence = 42 } in
  let initial = #{ text = ""; sequence = 0 } in
  let deliveries = ref 0 in
  let consume value =
    check (String.equal value.#text "data" && value.#sequence = 42);
    incr deliveries
  in
  let module S = Message_queues.Spsc in
  let queue = S.create ~capacity:4 ~initial () in
  let writer = Option.get (S.claim_writer queue) in
  let reader = Option.get (S.claim_reader queue) in
  check (S.try_write writer message);
  check (S.try_consume reader consume);
  check (!deliveries = 1);
  let module B = Message_queues.Spmc in
  let queue = B.create ~capacity:4 ~initial () in
  let writer = Option.get (B.claim_writer queue) in
  check (B.try_with_reader queue (fun reader ->
    check (B.try_write writer message);
    check (B.try_consume reader consume)));
  check (!deliveries = 2)

let () =
  ordinary_values ();
  inline_records ()
