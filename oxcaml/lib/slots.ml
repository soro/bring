type ('a : value mod portable contended) t =
  { data : 'a array @@ contended } [@@unboxed]

let create capacity initial = { data = Array.make capacity initial }

(* A contended array cannot normally be read or written. The queue protocols
   synchronize each slot independently. These are ordinary array primitives,
   including the GC write barrier and the correct representation for floats. *)
external read : ('a : value mod portable contended).
  'a array @ contended -> int -> 'a @@ portable = "%array_unsafe_get"
external write : ('a : value mod portable contended).
  'a array @ contended -> int -> 'a -> unit @@ portable = "%array_unsafe_set"

let[@inline always] unsafe_get t i = read t.data i
let[@inline always] unsafe_set t i x = write t.data i x
