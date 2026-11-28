module Q = Bring.Spsc_queue

let create () = Q.create ~capacity:8 ~initial:(ref 0) ()
