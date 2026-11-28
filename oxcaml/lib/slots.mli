@@ portable

(** Internal payload storage. Each caller must establish that the index is in
    bounds and that publication and reclamation order conflicting accesses to
    the same slot. Only values that can safely be shared across domains fit. *)
type ('a : value mod portable contended) t : value mod portable contended

val create : int -> 'a -> 'a t
val unsafe_get : 'a t -> int -> 'a
val unsafe_set : 'a t -> int -> 'a -> unit
