let () =
  ignore (Unix.alarm 45);
  let executable = Sys.argv.(1) in
  Unix.execv executable [| executable |]
