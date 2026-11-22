# bring

C++23 ring queues transfer fixed-size objects. Byte buffers transfer variable-length
records and let callers fill or borrow the payload in place.

| Use case | Fixed-size queues | Variable-length byte buffers |
| --- | --- | --- |
| One writer, one reader (SPSC) | [Banked and two-tier publication](docs/queues/spsc/README.md) | [Record banking with computed or cached segment addresses](docs/buffers/spsc/README.md) |
| One writer, each subscriber receives every record (SPMC broadcast) | [Two-tier publication and segment pins](docs/queues/spmc/README.md) | [Size-weighted banking and inline headers](docs/buffers/spmc/README.md) |
| Multiple producers, each item goes to one consumer (MPMC work sharing) | [Automatic ticket rotation](docs/queues/mpmc/README.md) or [caller-scheduled reset](docs/queues/mpmc/masked.md) | |

In the broadcast byte buffers, `SizeWeightedSpmcByteRing` packs frames tightly.
It rotates publication across cache lines more frequently for large records, and a
reader can consume several frames after acquiring one published end.
`InlineHeaderSpmcByteRing` publishes each frame through its aligned length word.
Inline led the primary tiny-record workloads, while size-weighted banking led
the 508-byte and mixed workloads with readers padded to their own writer’s
successful instruction count plus one. [Benchmark results](https://github.com/soro/bring/blob/2965b5064063703e2e312ee8b3b671676fc28750/docs/benchmarks/results/2026-11-21-spmc-byte-publication/README.md)

## Layout

C++ implementations live under `cpp/include/bring/`. The
`queues/` and `buffers/` directories group headers by `spsc/`, `spmc/` or
`mpmc/` as applicable. Tests and design guides use the same categories under `cpp/tests/` and `docs/`. The Rust SPSC
queue variants live in `rust/src/queues/spsc/`.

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
instruction-count probes, padding calibrator and published measurements for both
languages. Its `deps/bring` submodule selects the library revision. A normal
Bring build only needs the library and, when enabled, its correctness tests.
[Benchmark repository](https://github.com/soro/bring-benchmarks)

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

```sh
cargo test --workspace
cargo test -p bring --features loom
```

The Rust library builds from `rust/Cargo.toml`. Both languages can be built and tested independently.

## Buck2

The optional Buck2 build covers C++ headers and smoke tests, plus the Rust library
and its ordinary integration tests. It uses the bundled prelude and the local
Clang/mold toolchain.

```sh
buck2 build //:bring //:rust-bring //cpp:header_smoke
buck2 run //:header_smoke
buck2 test //:rust-tests
```
