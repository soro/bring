@@ portable

(** Bounded single-producer, single-consumer queues. The queue handle may be
    shared across domains. Each worker claims its private endpoint once and
    performs one operation at a time on it. *)
module Two_tier : sig @@ portable
  type ('a : value mod portable contended) t : value mod portable contended
  type ('a : value mod portable contended) writer
  type ('a : value mod portable contended) reader

  (** [capacity] is a power of two of at least two. [reclamation_segments]
      defaults to the smaller of four and [capacity]. [publication_block]
      defaults to the smaller of 64 and one segment. Both are powers of two.
      Slots initially hold [initial], but the queue starts empty. The backing
      array keeps its last payload in each slot until the writer reuses it. *)
  val create :
    ?reclamation_segments:int -> ?publication_block:int ->
    capacity:int -> initial:'a -> unit -> 'a t

  (** Claim in the domain that will use the endpoint. Further claims of the
      same role return [None], even if its endpoint has been discarded. *)
  val claim_writer : 'a t -> 'a writer option
  val claim_reader : 'a t -> 'a reader option

  (** [false] means the producer found no reclaimed slot. *)
  val try_write : 'a writer @ local -> 'a -> bool

  (** [This x] consumes an item. [Null] means the consumer saw no new
      publication. Neither result needs a wrapper allocation. *)
  val try_read : 'a reader @ local -> 'a or_null

  (** Release a just-completed segment when stopping at its boundary. The
      next read attempt also does this. A partial segment stays reserved. *)
  val release : 'a reader @ local -> unit
end

include module type of struct include Two_tier end

(** Low-level interface for the typed inline-record adapter generator. A
    correct adapter keeps its backing array private and performs exactly one
    slot operation per acquired index. *)
module For_generated : sig @@ portable
  type ('slots : value mod portable contended) t : value mod portable contended
  type ('slots : value mod portable contended) writer
  type ('slots : value mod portable contended) reader

  val create :
    ?reclamation_segments:int -> ?publication_block:int -> capacity:int ->
    make_slots:(int -> 'slots) -> unit -> 'slots t
  val claim_writer : 'slots t -> 'slots writer option
  val claim_reader : 'slots t -> 'slots reader option
  val release : 'slots reader @ local -> unit

  (** The adapter supplies a synchronous, non-reentrant store into its own
      storage. The store must fully initialize the indicated element before
      returning. An exception leaves the element unpublished. *)
  val try_write_slot :
    'slots writer @ local -> ('slots -> int -> unit) @ local -> bool

  (** Return the physical index of the next consumed element, or [-1] if
      empty. Copy the element immediately, before calling client code or
      performing another operation on the reader (including [release]). *)
  val take_index : 'slots reader @ local -> int
  val reader_slots : 'slots reader @ local -> 'slots
end
