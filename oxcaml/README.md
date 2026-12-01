# Experimental OxCaml queues

Use `Bring.Spsc_queue` for a single writer and reader, and
`Bring.Spmc_broadcast_queue` when each subscriber needs every publication
after it joins. Both are bounded and use two-tier publication with
`Stdlib.Atomic` operations. You can pass a boxed record by reference or store
an unboxed record directly in each slot. [Inline records](#inline-records) · [OxCaml API reference](#api-reference)

## Install from source

Use an opam switch with OxCaml 5.4.0-ox9. From the root of a Bring checkout,
pin the package from its language directory. [OxCaml compiler package](https://github.com/oxcaml/opam-repository/blob/main/packages/oxcaml-compiler/oxcaml-compiler.5.4.0-ox9/opam)

```sh
opam pin add bring . --subpath oxcaml
```

For an unpacked OxCaml-only source archive, run `opam install .` in the
directory containing `bring.opam`. Both routes install the `bring` library
and the `bring-inline` generator.

To run the first example in a new Dune project, create a `dune-project`
file containing `(lang dune 3.17)` and put this executable stanza in `dune`.

```dune
(executable
 (name example)
 (libraries bring))
```

## One writer and one reader

Save this as `example.ml` beside the `dune` file. Run `dune exec ./example.exe`
to publish and read back `42`.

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

The writer publishes every successful write on an exact cursor and the end of
each completed block on a second cache line. When the reader needs more items,
it checks the completed-block cursor first. If that cursor has not advanced
past the reader, it checks the exact cursor. That is how the example can read
`42` after a single write, even though the first block is still incomplete.
The reader caches the position it observed and returns capacity to the writer
in segments.
`Q.release reader` makes a completed segment available immediately when the
consumer stops exactly at its boundary. The next read attempt does this
automatically. Calling `release` leaves the reader claim in place.
[Two-tier publication algorithm](https://github.com/soro/bring/blob/main/docs/queues/spsc/README.md#two-tier-publication)

## Broadcast

```ocaml
module B = Bring.Spmc_broadcast_queue

let rec next (reader @ local) =
  match B.try_read reader with
  | This value -> value
  | Null -> Domain.cpu_relax (); next reader
```

Keep the read loop inside one `try_with_reader` callback. Each successful
registration starts at the tail observed while joining. Registering again
after each empty poll can skip records published between subscriptions.

```ocaml
let receive queue count =
  let consume (reader @ local) =
    for _ = 1 to count do
      Printf.printf "%d\n" (next reader)
    done
  in
  while not (B.try_with_reader queue consume) do Domain.cpu_relax () done
```

`try_with_reader` returns `false` when registration fails and the callback
did not run. It returns `true` when the callback returns, even if it consumed
zero items. Returning or raising ends the subscription. The callback is
`unyielding`, so a mode-checked effect cannot suspend it into an outer handler
and abandon its segment pin. A slow subscriber can hold up the writer when
the writer reaches the segment it must reuse.

The runnable example starts the publisher in another domain, waits for the
subscription to become active, and delivers 256 consecutive values through
16 slots. It stops after the agreed record count and propagates a publisher
exception to the subscriber while it is waiting. Both queues return `Null`
when they see no item on this attempt, including while the writer is still
running. Run `dune exec --profile release ./examples/broadcast.exe` from the
package directory. [Complete example](examples/broadcast.ml) · [Subscription and segment reuse algorithm](https://github.com/soro/bring/blob/main/docs/queues/spmc/README.md#admission-and-reclamation-invariants)

## Choosing the sizes

Both queues use the following geometry for ordinary values and inline
records. All three sizes must be powers of two. `create` raises
`Invalid_argument` for a size outside these bounds.

| Argument | Valid range (inclusive) | SPSC default | Broadcast default |
| --- | --- | --- | --- |
| `capacity` | 2 through `Sys.max_array_length` slots | Required | Required |
| `reclamation_segments` | 2 through `capacity` segments | `min 4 capacity` | `min 4 capacity` |
| `publication_block` | 1 through `segment_size` slots | `min 64 segment_size` | `min 8 segment_size` |

`segment_size = capacity / reclamation_segments`. Smaller segments let
the writer reuse slots sooner. Smaller publication blocks update the
completed-block cursor more often. With `publication_block = 1`, the OxCaml
writer updates both cursors on every write. Each successful write publishes
its item immediately at every block size.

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
Application code uses the generated module. The `For_generated` modules in
the library interfaces implement the storage protocol for the generator.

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

## Build and test

With an independently installed OxCaml toolchain, you can also install
directly from the package directory. The source release was tested with
Dune 3.24.2.

```sh
dune build --profile release @install
dune install --profile release bring
```

Run the checks from the OxCaml package directory (`oxcaml/` in the full
repository).

```sh
dune build --profile release
dune runtest --profile release
./test-installed
```

`test-installed` installs into a temporary prefix and runs a separate
client against that installation in native code and bytecode. The native
allocation checks and the two-domain broadcast example run as part of
`dune runtest`. The test runner gives the example 45 seconds to complete.

The Bring benchmark suite and its published measurements live in a separate
repository. [Benchmark repository](https://github.com/soro/bring-benchmarks)

### API reference

Run `dune build @doc` from `oxcaml/` and open
`_build/default/_doc/_html/bring/Bring/index.html`. The reference includes
OxCaml modes such as `local`, `once`, and `unyielding` in the signatures.

The optional `opam install --with-doc` build needs a registered `odoc`
package compatible with OxCaml 5.4.0-ox9. For a standalone source archive,
enable the pinned OxCaml documentation overlay in the active switch, then
install from the directory containing `bring.opam`. This revision of the
proposed overlay supplies `odoc.3.2.2+ox` and its compiler compatibility
constraint.
[OxCaml documentation overlay](https://github.com/oxcaml/opam-repository/pull/67)

```sh
opam repository add --this-switch ox9-docs \
  'git+https://github.com/avsm/oxcaml-opam-repository.git#8b878017a8c9132e07469d622ad5a5f0b9a52ef4'
opam install . --with-doc
```

Ordinary installation needs only the compiler and Dune. To browse the
HTML after installing with documentation, run `opam exec -- dune build @doc`
in the source directory and open the index above. For a direct Dune build,
a compatible `odoc` executable on `PATH` also works.
The following commands build the tested upstream revision in a tools
directory with the OxCaml switch active. [Upstream OxCaml 5.4.0-ox9 support](https://github.com/ocaml/odoc/commit/851fc1c85c676c24d782fa7d6b06d8c9e9b40320)

```sh
opam install astring camlp-streams 'cmdliner>=1.3.0' cppo 'crunch>=3.3.0' 'dune>=3.21' fmt fpath tyxml
git clone https://github.com/ocaml/odoc.git
git -C odoc checkout --detach 851fc1c85c676c24d782fa7d6b06d8c9e9b40320
(cd odoc && dune subst && dune build -p odoc,odoc-parser @install)
export PATH="$PWD/odoc/_build/install/default/bin:$PATH"
```

To render the two queue interfaces with the compiler's bundled `ocamldoc`,
run these commands from `oxcaml/`.

```sh
dune build
mkdir -p _build/interface-docs
ocamldoc -extension-universe beta -html -d _build/interface-docs \
  -I _build/default/lib/.bring.objs/byte lib/spsc_queue.mli lib/spmc_broadcast_queue.mli
```

Open `_build/interface-docs/index.html`. For an inline-record adapter, the
generated `.ml` file contains its public signature and the contract for each
operation.

## License

You may use Bring under either the [MIT License](LICENSE-MIT) or the
[Apache License, Version 2.0](LICENSE-APACHE).
