let spawn (f @ portable once) =
  Domain.Safe.spawn (fun () ->
    Printexc.record_backtrace true;
    try f () with exn ->
      (* A peer spinning on the queue may never reach Domain.join. *)
      Printexc.default_uncaught_exception_handler exn (Printexc.get_raw_backtrace ());
      Unix._exit 2)
