# Experimental OxCaml queues

Use `Bring.Spsc_queue` for a single writer and reader, and
`Bring.Spmc_broadcast_queue` when each subscriber needs every publication
after it joins. Both are bounded and use two-tier publication with
`Stdlib.Atomic` operations. You can pass a boxed record by reference
or [store an unboxed record directly in each slot](#inline-records).

## One writer and one reader

```ocaml
module Q = Bring.Spsc_queue

let queue = Q.create ~capacity:4096 ~initial:0 ()
let writer = Option.get (Q.claim_writer queue)
let reader = Option.get (Q.claim_reader queue)

let () =
  if not (Q.try_write writer 42) then failwith "queue full";
  match Q.try_read reader with
  | This value -> Printf.printf "%d\n" value
  | Null -> failwith "expected the published value"
```

For concurrent use, share the queue and claim each endpoint inside the domain
that will use it. Each SPSC endpoint can be claimed once. A failed write leaves
the item with the caller. An empty read returns `Null`. The successful result
`This value` uses OxCaml's nullable representation, so returning a value
requires no option wrapper allocation.

The writer publishes every successful write on an exact cursor and also
publishes the end of each completed block on a second cache line. A reader
checks the completed-block cursor first when it refills its cached position,
then reads locally up to the acquired position. It returns capacity to the
writer in segments.
`Q.release reader` makes a completed segment available immediately when the
consumer stops exactly at its boundary. The next read attempt does this
automatically. Configure the queue with `~reclamation_segments` and
`~publication_block`.
[SPSC design](https://github.com/soro/bring/blob/main/docs/queues/spsc/README.md)

## Broadcast

```ocaml
module B = Bring.Spmc_broadcast_queue

let queue = B.create ~capacity:4096 ~initial:0 ()
let writer = Option.get (B.claim_writer queue)

let () =
  let joined = B.try_with_reader queue (fun reader ->
    if not (B.try_write writer 17) then failwith "queue full";
    match B.try_read reader with
    | This value -> assert (value = 17)
    | Null -> failwith "expected the published value")
  in
  assert joined
```

A subscriber starts at the current publication position. The callback keeps its
subscription active and releases its segment pin on return or exception. A
registration racing with another subscriber or the writer can return `false`.
The caller chooses when to retry. The callback is `unyielding`, so a
mode-checked effect cannot suspend it into an outer handler and abandon its
pin. Keep the subscription around the whole read loop. A slow subscriber can
hold up the writer when the writer reaches the segment it must reuse. Registration and
segment handoff do the shared accounting, and the reader keeps its steady-state
cursors locally. [Broadcast design](https://github.com/soro/bring/blob/main/docs/queues/spmc/README.md)

## Inline records

Declare your payload as an unboxed record in your application. For example,
in `payloads.ml`:

```ocaml
type message = #{ payload : string; sequence : int }
```

Add this rule to the consuming target's `dune` file and include
`message_queues` in its module list if the target has an explicit list. The
target links `bring` and uses `-extension-universe beta`.

```dune
(rule
 (target message_queues.ml)
 (action
  (with-stdout-to %{target}
   (run %{bin:bring-inline} Payloads.message))))
```

The build generates `Message_queues.Spsc` and `Message_queues.Spmc`. The
generator preserves the representation of the type you pass. The compiler
uses that layout for slot loads, stores and GC barriers. Both modules share
their publication and reclamation code with the ordinary-value queues.

| Record declaration in `Payloads` | Type passed to `bring-inline` | What a slot holds |
| --- | --- | --- |
| `type message = #{ ... }` | `Payloads.message` | The record fields |
| `type packet = { ... }` | `Payloads.packet#` | The fields of the record's implicit unboxed form |
| `type packet = { ... }` | `Payloads.packet` | A reference to the original heap record |

The ordinary-value API stores a reference to an existing boxed record, so
readers receive the same record. Scalar `float` payloads use OCaml's
specialized float arrays. A read preserves the numeric value and can
allocate a fresh float box.

```ocaml
module Q = Message_queues.Spsc

let queue = Q.create ~capacity:4096 ~initial:#{ payload = ""; sequence = 0 } ()
let writer = Option.get (Q.claim_writer queue)
let reader = Option.get (Q.claim_reader queue)

let send payload sequence = Q.try_write writer #{ payload; sequence }

let receive handle =
  Q.try_consume reader (fun message -> handle message.#payload message.#sequence)
```

For this unboxed message, `try_write` stores the fields directly in the slot.
`try_consume` copies the fields out and advances the reader before calling the
callback. On an empty queue it returns `false` and skips the callback. The
callback can read again on the same endpoint without invalidating the first
record. If it raises, the first record has already been consumed. Broadcast
subscribers use the same
`try_consume` inside `Message_queues.Spmc.try_with_reader`.

The example stores one reference and one tagged integer and preserves the GC
write barrier on the string reference.
A pointer-free payload such as
`type descriptor = #{ sequence : int64_u; length : int64_u }` has no payload
write barriers and the GC skips its slot contents.

The zero-allocation tests cover **native executables** compiled to machine
code by `ocamlopt`. After setup, the tested write/consume loops allocate zero
OCaml heap bytes per record, for both pointer-free descriptors and records
holding existing strings. Bytecode compiled by `ocamlc` runs under
`ocamlrun` and can allocate during the same operations. Queue creation,
constructing a new heap payload such as a string, and allocations in client
callbacks have their usual costs.

OxCaml 5.4.0-ox9 requires a flat product array to have fields that are all
GC-scannable or all safe for the GC to ignore. A managed reference can share
a slot with a tagged `int`. A managed reference and a raw `int64_u` cannot
share a flat slot in this compiler. All payload fields must also be safe to
share across domains.

## Payloads and storage

`initial` supplies a valid value for every slot before the queue becomes
visible to the GC. Reading an item copies its value or reference. A slot can
retain a reference to a delivered item until the writer overwrites it or the
queue is collected. Published payloads must be safe to share across domains.
Integers and immutable records of shareable fields fit this model.

The shared queue has a `portable contended` type. A claimed endpoint has
domain-local mutable cursors. `Domain.Safe.spawn` can capture the queue and
claim an endpoint in the new domain. In the broadcast API, the callback takes
a `local` reader, so retaining it after its pin is released is a type error.
Both representations keep the backing array private. The queue's publication
and reclamation protocol orders accesses to each slot.

Queue operations assume they run to completion. Code that uses asynchronous
exceptions to interrupt an operation mid-publication or mid-handoff cannot
rely on continuing to use that queue. Ordinary exceptions raised by the
subscriber's callback run the subscription cleanup.

## Install from source

Use an opam switch with OxCaml 5.4.0-ox9. Opam selects a Dune version
compatible with that switch. [OxCaml compiler package](https://github.com/oxcaml/opam-repository/blob/main/packages/oxcaml-compiler/oxcaml-compiler.5.4.0-ox9/opam)

From the root of a Bring checkout, tell opam which directory contains the
package.

```sh
opam pin add bring . --subpath oxcaml
```

From an unpacked OxCaml-only source archive, run `opam install .` in the
directory containing `bring.opam`. Both paths install the `bring` library
and the `bring-inline` generator. Downstream Dune targets link
`(libraries bring)`. [Inline record example](#inline-records)

With an independently installed OxCaml toolchain, you can also install
directly from the package directory. The source release was tested with
Dune 3.24.2.

```sh
dune build --profile release @install
dune install --profile release bring
```

## Build and test

Run the checks from the OxCaml package directory (`oxcaml/` in the full
repository).

```sh
dune build --profile release
dune runtest --profile release
./test-installed
```

`test-installed` installs into a temporary prefix and runs a separate
client against that installation in native code and bytecode. The native
allocation checks run as part of `dune runtest`.

In the benchmark repository, `oxcaml/` contains the scalar workloads and
`cpp/queues/atomic_order/` runs the C++ memory-order controls.
[bring-bench repository](https://github.com/soro/bring-benchmarks)

## License

You may use Bring under either the [MIT License](LICENSE-MIT) or the
[Apache License, Version 2.0](LICENSE-APACHE).
