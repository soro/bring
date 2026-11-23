# SPSC queue proofs

The first target is Bring’s fixed-size, banked SPSC queue. Its writer initializes
a whole batch, then release-stores the batch end once into each publication bank
the batch touched. A reader that sees any one of those stores can consume the
whole prefix. The tricky case comes at the next poll. The reader can change
banks while the writer is still in its publication loop, and the counter value
in the new bank may have wrapped many times. [C++ implementation](../cpp/include/bring/queues/spsc/banked_spsc_queue.hpp) · [Queue design](../docs/queues/spsc/README.md)

## What is verified?

The modeled constructor starts with finite allocated storage. It initializes
the cursors and splits ownership into one writer and one reader. The scalar
operations each return their endpoint on success and failure, so their proofs
apply to the next call, including after a physical slot is reused. The model
gives proof-only identities to successive uses of the same slot. It creates
these identities on demand. [Construction](spsc/CreateEndpoints.v) · [Endpoint state](spsc/Endpoints.v) · [Ticket ownership](spsc/TicketSupply.v)

For a complete client example, `forked_fifo_copy` initializes a fresh queue,
forks a writer to offer a finite sequence, and has the reader copy into a
caller-owned buffer. Both stop at their first failed call. For any interleaving,
if the reader returns count `k`, the first `k` destinations hold the first
`k` input values in order. The suffix retains its initial value. The theorem
allows `k = 0`, including when the reader runs before the writer.
[Forked client proof](spsc/ScalarClient.v)

| Question | Result |
| --- | --- |
| Can the producer overwrite an unread slot? | A successful write needs either an unused slot on the first lap or permission from a reader release covering the old ticket. The writer keeps its permission to write the publication banks after each call. [Scalar writer](spsc/ScalarWriter.v) · [Slot array](spsc/SlotArray.v) |
| What does a reader receive? | The scalar reader checks its private limit, refreshes its bank when needed, and copies the value for its next ticket. A failed poll preserves the caller’s output. An explicit segment release can leave the old private limit at the current position. The next read rebuilds it using the new segment boundary. [Scalar reader](spsc/ScalarReader.v) |
| What makes the readable count exact after wrap? | Each publication carries evidence that the reader had progressed far enough for the writer to issue that ticket. Combined with the reader’s current position, this bounds an acquired end by one capacity ahead. Cross-bank coherence supplies the lower bound discussed below. [Reader progress](spsc/ReaderProgress.v) · [Bank history](spsc/BankHistory.v) |
| What happens when a callback borrows several slots? | Given a prepared readable range, the callback receives the contiguous cells and their FIFO values. It must return ownership before the reader can publish the completed segments. An implementation of a copying callback satisfies that contract. [Batch reader](spsc/ReadBatch.v) |
| Do the endpoints agree about occupancy? | Bringing their two ownership assertions together proves `grant ≤ released ≤ read position ≤ cached publication ≤ issued ≤ read position + capacity`. This observation requires no extra queue loads. [Endpoint agreement](spsc/EndpointAgreement.v) |

There is also a trace proof over arbitrary input values. Writes update physical
slots at `ticket mod capacity`; reads obtain their results from those slots.
For every reachable execution in that model, the returned list is a prefix of
the published input list, and every unread resident slot contains the value
for its ticket. The first bank store can expose a whole batch while the other
stores are still pending. [FIFO trace](spsc/FifoExecution.v) · [Physical bank execution](spsc/BankExecution.v)

## What can a successful poll mean?

The Rust reader uses `end.wrapping_sub(pos).wrapping_sub(1) < capacity`.
`rust_available_eq_range` proves that this accepts exactly the distances
from one through capacity for every pair of cursor words whenever capacity
fits in a counter word. At distance zero,
the second subtraction wraps to the largest word, which the check rejects.
The FIFO poll proof uses the Rust expression on the word returned by the acquire.
[Rust reader](../rust/src/queues/spsc.rs) · [Arithmetic proof](spsc/BankGeometry.v) · [FIFO poll proof](spsc/FifoPoll.v)

`poll_after_acquired_batch` proves that the unsigned availability check succeeds
**if and only if the sampled store’s absolute end is ahead of the reader**. It
holds for an arbitrary number of wraps. The theorem permits an acquire to see an
older store and return empty while newer data exists. It also permits the
previous batch to have published to only its first bank when the reader observed
it. [BankHistory.v](spsc/BankHistory.v)

For example, take an eight-slot ring, two banks, two slots per publication block
and an eight-bit counter. Suppose a completed batch covering tickets 252 and 253
published end 254 to bank 0. The writer then fills tickets 254, 255 and 256. It
publishes end 257, encoded as 1, first to bank 1 and then to bank 0. A reader
waiting at 254 can acquire the **first** store and read all three items. Its
next poll, at 257, goes to bank 0.

That poll may still see 254. The unsigned distance is 253, so the reader rejects
it. It may see 1, which gives distance zero. A much older store of 2 would give
distance one and falsely authorize a read. The acquire on bank 1 imported the
writer’s earlier bank-0 store of 254, so the later poll cannot read a modification
older than that store. The proof orders modifications by their identities and
timestamps even when the stored words repeat. [PublicationViews.v](spsc/PublicationViews.v)

Two distances explain why the result generalizes. The batch that carried the
reader to its present ticket was at most one capacity long. Looking back one
bank rotation before that batch finds an earlier store on the next poll’s bank,
at most another capacity away. Initialization covers the first rotation. Thus a
stale sample is at most two capacities behind, while a forward sample is at
most one capacity ahead. The intervals remain distinguishable after unsigned
wrap because capacity and the counter modulus are powers of two. The C++ bound
`capacity <= max_counter / 2` therefore implies `capacity <= modulus / 4`.
[BankGeometry.v](spsc/BankGeometry.v) · [Capacity.v](spsc/Capacity.v)

## How the proof fits together

| Source operation | Checked result |
| --- | --- |
| Select a bank and publish a batch | The mask on the wrapped ticket selects the logical bank. The capped loop visits each touched bank exactly once, including when a batch spans several rotations. Each store carries the full prepared prefix. [BankGeometry.v](spsc/BankGeometry.v) · [ProducerSnapshots.v](spsc/ProducerSnapshots.v) |
| Acquire a prefix and change banks | ORC11 transfers the releasing writer’s current view to the acquiring reader. Coherence then puts a lower bound on the modification a later poll may observe on another bank. The proof also shows that a relaxed poll alone leaves the view of other locations unchanged. [PublicationViews.v](spsc/PublicationViews.v) |
| Check for unsigned wrap and cache the read limit | The completed publication loops give a recent store on the target bank. The capacity protocol bounds how far ahead a sampled end can be. Together these facts justify the availability test. Within the acquired window, unsigned subtraction gives the exact item count and the scalar limit is the earlier of the publication and segment ends. [BankHistory.v](spsc/BankHistory.v) · [BankGeometry.v](spsc/BankGeometry.v) |
| Access ordinary payload memory | In iRC11, the bank’s release carries a persistent certificate for a prefix. It can go to several banks. Reading a particular ticket also requires its exclusive token. The proved program can read the expected value and pass ownership back for a later write to the same slot. [BankProtocol.v](spsc/BankProtocol.v) |
| Poll and copy one item | The modeled slow path executes the acquire, both distance comparisons and the payload copy. Success writes the value for the requested ticket. Failure preserves the output and the exclusive token for a retry. [GuardedRead.v](spsc/GuardedRead.v) |
| Reclaim a segment and reuse a slot | At an issued ticket `t` that reuses storage, `t - capacity` is strictly below a reclamation end the producer acquired. The reader has finished those payload accesses. The reverse ORC11 handoff imports a non-atomic read’s identifier into the producer view. [Capacity.v](spsc/Capacity.v) · [PublicationViews.v](spsc/PublicationViews.v) |

The capacity model allows independent reader and writer steps, delayed
reclamation and stale coherent loads. Its upper-bound proof even permits the
reader to advance arbitrarily far. This makes it possible to use that bound to
justify reads without assuming that reads were already safe.

The separation-logic proof records observations of completed bank stores as
ghost state. A later release can carry one of those observations to a reader
that has skipped that bank entirely. This supplies the lower bound on the
reader’s next poll. The proof adds no loads, per-ticket tokens or history
storage to the queue implementation.

## Proof boundary

The scalar program proofs use iRC11’s language. They model atomic metadata
and ordinary payload accesses, with machine words for cursors and logical
tickets for reasoning. The writer and reader specifications share a sequence
of intended input values. The FIFO trace model accepts arbitrary input lists.
The bank execution and FIFO poll proofs identify the conditions under which
an actual ORC11 poll induces the corresponding FIFO transition.
[Bank-to-FIFO projection](spsc/FifoPoll.v)

A refinement from a complete native execution must still relate **all** its
operations to one such trace. C++ object lifetimes, Rust borrows, pointer
provenance, and callbacks in native code are outside the modeled language.
The batch-reader theorem starts after preparation has established its acquired
range. The forked client exercises the full modeled scalar path.
The safety results allow a stale observation to return full or empty. Eventual
success and a client-level COMPASS linearizability specification remain open.
[COMPASS](https://plv.mpi-sws.org/compass/) · [Pinned research artifact](https://doi.org/10.5281/zenodo.10933398)

For the exact toolchain and the command that independently checks the proof
terms and their imported dependencies, see [Building the proofs](SETUP.md).

Bring’s proof sources share the [project license](../LICENSE). The iRC11
artifact and its dependencies carry their own license notices.
