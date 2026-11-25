# bring

Bring provides bounded queues and byte buffers in C++23, Rust and Mojo.
Queues transfer fixed-size values. Byte buffers transfer variable-length records
and let callers fill or borrow the payload in place.

| Use case | Fixed-size queues | Variable-length byte buffers |
| --- | --- | --- |
| One writer, one reader (SPSC) | [Banked and two-tier publication](docs/queues/spsc/README.md) | [Record banking with computed or cached segment addresses](docs/buffers/spsc/README.md) |
| One writer, each subscriber receives every record (SPMC broadcast) | [Two-tier publication and the C++ banked variants](docs/queues/spmc/README.md) | [Size-weighted banking and inline headers](docs/buffers/spmc/README.md) |
| Multiple producers, each item goes to one consumer (MPMC work sharing) | [Automatic ticket rotation](docs/queues/mpmc/README.md) or [caller-scheduled reset](docs/queues/mpmc/masked.md) | |

In the broadcast byte buffers, `SizeWeightedSpmcByteRing` packs frames tightly.
It rotates publication across cache lines more frequently for large records, and a
reader can consume several frames after acquiring one published end.
`InlineHeaderSpmcByteRing` publishes each frame through its aligned length word.
Inline led the primary tiny-record workloads, while size-weighted banking led
the 508-byte and mixed workloads with readers padded to their own writer’s
successful instruction count plus one. [Benchmark results](https://github.com/soro/bring/blob/2965b5064063703e2e312ee8b3b671676fc28750/docs/benchmarks/results/2026-11-21-spmc-byte-publication/README.md)

## Layout

The [C++ headers](cpp/include/bring/), [Rust crate](rust/src/) and
[Mojo package](mojo/bring/) group implementations by use case. Each language
has its own correctness tests. The [design guides](docs/) describe the shared protocols.
The [SPSC proofs](proofs/README.md) model banked publication and segment
reclamation under release/acquire memory ordering.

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

## Benchmarks

The independent `bring-bench` project contains the workloads, external adapters,
instruction-count probes, padding calibrator and published measurements for
C++ and Rust. Its `deps/bring` submodule selects the library revision. A normal
Bring build only needs the library and, when enabled, its correctness tests.
[Benchmark repository](https://github.com/soro/bring-benchmarks)

## Mojo

Use Mojo 1.2.0 and add `mojo/` to the import path. Its typed broadcast queue
uses global two-tier publication. Move a writer or reader to its worker, copy a subscription handle
to admit broadcast readers, or distribute a fixed set of MPMC endpoints.
Typed queues lend the actual slot through `try_fill_slot` and `try_consume_ref`.
Typed writers also accept a value-returning factory. Byte writers lend the final
payload to a fill callback. [Mojo API and examples](mojo/README.md)

## Rust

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
cargo test -p bring --features loom
```

The `loom` feature switches typed SPSC and SPMC to model-only synchronization.
A dependency can enable it for an application through Cargo feature unification.
Use it in a separate test invocation. [Running the Loom tests](rust/README.md#loom-model-tests)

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
