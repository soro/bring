# bring

Bring provides bounded queues and byte buffers in C++23, Rust and Mojo.
Queues transfer fixed-size values. Byte buffers transfer variable-length records
and let callers fill or borrow the payload in place.

| Use case | Fixed-size queues | Variable-length byte buffers |
| --- | --- | --- |
| One writer, one reader (SPSC) | [Banked and two-tier publication](docs/queues/spsc/README.md) | [Record banking with computed or cached segment addresses](docs/buffers/spsc/README.md) |
| One writer, each subscriber receives every record (SPMC broadcast) | [`SpmcBroadcastQueue`](docs/queues/spmc/README.md) | [Size-weighted banking and inline headers](docs/buffers/spmc/README.md) |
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

Use Mojo 1.2.0 and add `mojo/` to the import path. All nine active designs
are available. Move a writer or reader to its worker, copy a subscription handle
to admit broadcast readers, or distribute a fixed set of MPMC endpoints.
Typed writers accept an in-place factory. Byte writers lend the final payload
to a fill callback. [Mojo API and examples](mojo/README.md)

## Reproducing earlier experiments

Commit `4cd424c` contains the byte-buffer experiments, their comparison
programs, calibration data and reproduction scripts. Use a detached worktree
to run the commands from the November byte-buffer reports in their original
layout.

```sh
git worktree add --detach ../bring-byte-experiments 4cd424c
cd ../bring-byte-experiments
```

Commit `93763ed` preserves the earlier fixed-size queue experiments.
The [original broadcast byte-buffer prototype](cpp/include/bring/buffers/spmc/legacy/optimized_broadcast_buffer.hpp)
is kept for future work. Its [design notes](docs/queues/spmc/README.md#what-was-unsafe-in-the-earlier-experiments)
describe the reuse problems that prompted the current segment-pin protocol.

## Rust

```rust
use bring::queues::spsc::SpscQueue;

let (mut writer, mut reader) = SpscQueue::<u64, 1024>::create();
assert_eq!(writer.try_push(42), Ok(()));
assert_eq!(reader.try_pop(), Some(42));
```

The typed queues accept `Copy` values. A broadcast queue also requires
`Send + Sync` because several readers can borrow the same value. Move an
endpoint to its worker. For zero-copy reads, `try_consume` lends the record
for the duration of a callback. Byte writers can fill an initialized slice
with `try_write_with`. The MPMC module requires target support for 64-bit atomics.

When migrating from the prototype Rust crate, choose
`bring::queues::spsc::TwoTierSpscQueue` to keep exact and coarse writer
cursors. The current `SpscQueue` alias selects banked publication. The
three prototype implementations and their guard APIs are available at
commit `2965b50`.

```sh
cargo test --workspace
cargo test -p bring --features loom
```

The optional `loom` feature instruments the typed SPSC and SPMC queues for
bounded concurrency tests. Use the default features for ordinary applications.

## Buck2

The optional Buck2 build covers C++ headers and smoke tests, plus the Rust library
and its ordinary integration tests. It uses the bundled prelude and the local
Clang/mold toolchain.

```sh
buck2 build //:bring //:rust-bring //cpp:header_smoke
buck2 run //:header_smoke
buck2 test //:rust-tests
```
