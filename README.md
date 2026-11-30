# bring

Bring provides bounded queues for fixed-size values and ring buffers for
variable-length records in C++23, Rust and Mojo. Choose a structure by who
writes each item and who needs to receive it.

| Use case | Fixed-size queues | Variable-length byte buffers |
| --- | --- | --- |
| One writer, one reader (SPSC) | [`BankedSpscQueue` and `TwoTierSpscQueue`](docs/queues/spsc/README.md) | [`RecordBankedSpscByteRing` and `CachedRecordBankedSpscByteRing`](docs/buffers/spsc/README.md) |
| One writer, each subscriber receives every item after joining (SPMC broadcast) | [`SpmcBroadcastQueue`](docs/queues/spmc/README.md) | [`SizeWeightedSpmcByteRing` and `InlineHeaderSpmcByteRing`](docs/buffers/spmc/README.md) |
| Multiple writers and readers, one reader per item (MPMC work sharing) | [`RotatingMaskedMpmcQueue` (automatic rollover)](docs/queues/mpmc/README.md) or [`MaskedMpmcQueue` (caller-scheduled reset)](docs/queues/mpmc/masked.md) | — |

The SPSC queues reduce traffic on shared cache lines. A reader loads the
writer's published position, then consumes items up to that position using
its own cursor. The banked queue rotates publication across cache lines.
The two-tier queue has a separate cursor for completed blocks, which a reader
checks first. Both publish each successful scalar write before returning,
even if the writer stops halfway through a block. MPMC readers can also
discover a range of ready items at once, then claim individual tickets.

The byte rings let the writer fill a record in place and readers borrow its
payload. In broadcast mode, a subscriber can hold up the writer when the
writer needs to reuse a segment that the subscriber still holds.

## API reference

| Language | Where to start |
| --- | --- |
| C++23 | [C++ reference and Doxygen build instructions](cpp/README.md). Generate HTML for the public types and their endpoint methods. |
| Rust | [Rust API reference](rust/README.md#api-reference). Run `cargo doc -p bring-queues --no-deps --open` from the repository root. |
| Mojo | [Mojo API reference and examples](mojo/README.md#api-reference). The guide covers the endpoint methods and explains how to generate the compiler's JSON reference. |
| OxCaml (experimental) | [Two-tier SPSC and SPMC broadcast queues](oxcaml/README.md) for ordinary values and [inline unboxed records](oxcaml/README.md#inline-records). |

The design guides in the table above explain the algorithms shared by the
three languages. The [SPSC proofs](proofs/README.md) model banked publication
and segment reclamation under release/acquire memory ordering.

## C++

```sh
cmake --preset clang-mold-debug
cmake --build --preset clang-mold-debug --parallel
ctest --preset clang-mold-debug
```

Use `clang-mold-release` for optimized builds. A regular CMake configuration also
works, including `cmake -S cpp -B build/cpp` for C++ alone. Consumers can use the
`bring::bring` target or installed CMake package. All headers require C++23.
Use the same `NDEBUG` setting across translation units that include Bring headers.
Standalone builds enable Bring's tests by default. A parent using CTest and
`add_subdirectory` can opt in with `BRING_BUILD_TESTS=ON`.
`BUILD_TESTING=OFF` disables the tests in either configuration.

Keep each endpoint on one thread at a time and synchronize any handoff. Keep
references, pointers, and spans borrowed from the queue within their callbacks.
Wait for a callback or payload constructor to return before operating on,
moving, resetting, or destroying its endpoint.

```cpp
#include <bring/queues/spsc/spsc_queue.hpp>

auto [writer, reader] = bring::BankedSpscQueue<int, 1024>::create();
if (writer.try_write(42)) {
    int value;
    if (reader.try_read(value)) {
        // use value
    }
}
```

## Rust

Use `bring-queues` in Cargo dependencies and `bring` in Rust code.

```rust
use bring::queues::spsc::SpscQueue;

let (mut writer, mut reader) = SpscQueue::<u64, 1024>::create();
assert_eq!(writer.try_push(42), Ok(()));
assert_eq!(reader.try_pop(), Some(42));
```

The typed queues accept `Copy` values. A broadcast queue also requires
`Send + Sync` because several readers can borrow the same value. Move an
endpoint to its worker. Typed SPSC and broadcast readers can borrow an item
with `try_consume`. Byte writers can fill an initialized slice with
`try_write_with`. Rust MPMC writers accept an already constructed value with
`try_push`, and readers take ownership of their copy with `try_pop`. Constructing
the value before claiming a ticket allows the caller to unwind without leaving
a hole in the queue. The MPMC module requires target support for 64-bit atomics.

The `SpscQueue` alias selects banked publication. Use `TwoTierSpscQueue` for
separate exact and completed-block publication cursors.

```sh
cargo test --workspace
cargo test -p bring-queues --features loom
```

The `loom` feature switches typed SPSC and SPMC to model-only synchronization.
A dependency can enable it for an application through Cargo feature unification.
Use it in a separate test invocation. [Running the Loom tests](rust/README.md#loom-model-tests)

## Mojo

Use Mojo 1.2.0 and add `mojo/` to the import path. Move a writer or reader to
its worker, copy a subscription handle to admit broadcast readers, or distribute
a fixed set of MPMC endpoints. Typed queues lend the slot through
`try_fill_slot` and `try_consume_ref`. Typed writers also accept a
value-returning factory. Byte writers lend the final payload to a fill callback.
[Mojo examples](mojo/README.md)

## Benchmarks

The independent `bring-bench` project contains the workloads, external
adapters, instruction-count probes and published measurements for C++ and Rust.
Its `deps/bring` submodule pins the library revision. [Benchmark repository](https://github.com/soro/bring-benchmarks)

For example, in the broadcast byte-ring comparison, inline headers led on
tiny records. Size-weighted banking led on 508-byte and mixed-size records
when reader work was padded to the writer's successful instruction count plus
one. [Workloads, padding and results](https://github.com/soro/bring/blob/2965b5064063703e2e312ee8b3b671676fc28750/docs/benchmarks/results/2026-11-21-spmc-byte-publication/README.md)

## Buck2

The optional Buck2 build covers C++ headers and smoke tests, plus the Rust library
and its ordinary integration tests. It uses the bundled prelude and the local
Clang/mold toolchain.

```sh
buck2 build //:bring //:rust-bring //cpp:header_smoke
buck2 run //:header_smoke
buck2 test //:rust-tests
```

## License

You may use the original Bring code, documentation, tests and proofs under
either the MIT License or the Apache License, Version 2.0. [License terms](LICENSE)
