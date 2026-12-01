@@ portable

(** Bounded single-producer, single-consumer queues. The queue handle may be
    shared across domains. Each worker claims its private endpoint once and
    performs one operation at a time on it. *)
module Two_tier : sig @@ portable
  type ('a : value mod portable contended) t : value mod portable contended
  type ('a : value mod portable contended) writer
  type ('a : value mod portable contended) reader

  (** Create an empty queue with [capacity] slots, each initialized to
      [initial]. A slot retains its last payload until it is reused.

      All three sizes must be powers of two. [capacity] lies between two and
      [Sys.max_array_length]. [reclamation_segments] lies between two and
      [capacity] and defaults to [min 4 capacity]. A segment contains
      [capacity / reclamation_segments] slots. [publication_block] lies between
      one and that segment size and defaults to [min 64 segment_size].

      Raises [Invalid_argument] if any size violates these bounds. *)
  val create :
    ?reclamation_segments:int -> ?publication_block:int ->
    capacity:int -> initial:'a -> unit -> 'a t

  (** Claim the writer in its owning domain. Further claims return [None],
      even after the writer is discarded. *)
  val claim_writer : 'a t -> 'a writer option

  (** Claim the reader in its owning domain. Further claims return [None],
      even after the reader is discarded. *)
  val claim_reader : 'a t -> 'a reader option

  (** [false] means the producer found no reclaimed slot. *)
  val try_write : 'a writer @ local -> 'a -> bool

  (** [This x] consumes an item. [Null] means the consumer saw no new
      publication on this attempt. The caller supplies any end-of-stream
      signal. Neither result needs a wrapper allocation. *)
  val try_read : 'a reader @ local -> 'a or_null

  (** Return a just-completed segment to the writer when stopping at its
      boundary. The next read attempt also does this. A partial segment
      stays reserved. The caller keeps its reader claim. *)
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

  (** Use the sizes and defaults of {!Two_tier.create}. [make_slots capacity]
      must allocate a fresh store with that many initialized elements. *)
  val create :
    ?reclamation_segments:int -> ?publication_block:int -> capacity:int ->
    make_slots:(int -> 'slots) -> unit -> 'slots t

  (** Claim the sole writer as in {!Two_tier.claim_writer}. *)
  val claim_writer : 'slots t -> 'slots writer option

  (** Claim the sole reader as in {!Two_tier.claim_reader}. *)
  val claim_reader : 'slots t -> 'slots reader option

  (** Release a completed segment as in {!Two_tier.release}. *)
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

  (** Backing store for the index returned by {!take_index}. Keep it private
      to the adapter. *)
  val reader_slots : 'slots reader @ local -> 'slots
end
