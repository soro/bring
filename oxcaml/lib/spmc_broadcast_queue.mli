@@ portable

(** A bounded, single-writer broadcast queue. Every subscriber receives the
    complete suffix published after it joins. A slow subscriber can stop the
    writer from reusing a segment. *)

type ('a : value mod portable contended) t : value mod portable contended
type ('a : value mod portable contended) writer
type ('a : value mod portable contended) reader

val create :
  ?reclamation_segments:int -> ?publication_block:int -> capacity:int -> initial:'a ->
  unit -> 'a t
(** [capacity] and [reclamation_segments] are powers of two, with
    [2 <= reclamation_segments <= capacity]. [publication_block] is a power
    of two between one and the segment size. Defaults are [min 4 capacity]
    segments and [min 8 segment_size] slots per publication block.
    [initial] fills the backing array for the GC. It is never published by
    construction. *)

val claim_writer : 'a t -> 'a writer option
(** Claim the sole writer in its owning domain. Every subsequent claim returns
    [None], including after the original writer has been dropped. *)

val try_write : 'a writer @ local -> 'a -> bool
(** Publish one item for every active reader. Return [false] when a reader
    still pins the segment needed for reuse. *)

val try_with_reader :
  'a t -> ('a reader @ local unyielding -> unit) @ local once unyielding -> bool
(** Join at the committed tail observed during registration. A race with other
    registrations or a segment transition can return [false] without running
    the callback. On success the reader is scoped to the callback. Returning
    or raising releases its segment pin. The callback may handle effects
    internally but cannot suspend the pin into an enclosing effect handler. *)

val try_read : 'a reader @ local -> 'a or_null
(** Return [This value] for the next item and advance this reader. [Null]
    means the reader is caught up. A successful read needs no wrapper
    allocation. *)

(** Protocol used by generated payload modules. The storage implementation
    forms part of the queue's trusted code. *)
module For_generated : sig @@ portable
  type ('s : value mod portable contended) t : value mod portable contended
  type ('s : value mod portable contended) writer
  type ('s : value mod portable contended) reader

  (** Allocate a fresh backing store with [capacity] initialized slots. The
      generated module keeps the store and all accessors private. *)
  val create :
    ?reclamation_segments:int -> ?publication_block:int -> capacity:int ->
    make_slots:(int -> 's) -> unit -> 's t
  val claim_writer : 's t -> 's writer option
  val try_with_reader :
    's t -> ('s reader @ local unyielding -> unit) @ local once unyielding -> bool

  (** On success, fill the given slot completely before publishing. The fill
      performs only the payload store. It must not reenter the writer. *)
  val try_write_slot : 's writer @ local -> ('s -> int -> unit) @ local -> bool

  (** Return [-1] if empty. On success, advance the reader and return its
      physical slot index. Load the entire payload from [reader_slots]
      immediately, before invoking user code or operating on the same reader.
      The protected slot may be reused after a later segment handoff. *)
  val take_index : 's reader @ local -> int
  val reader_slots : 's reader @ local -> 's
end
