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
successful instruction count plus one. [Benchmark results](docs/benchmarks/results/2026-11-21-spmc-byte-publication/README.md)

## Layout

C++ implementations live under `cpp/implementations/include/bring/`. The
`queues/` and `buffers/` directories group headers by `spsc/`, `spmc/` or
`mpmc/` as applicable. Tests, benchmark drivers and design guides use the
same categories under `cpp/tests/`, `cpp/benchmarks/` and `docs/`.
External adapters live in `cpp/benchmarks/comparisons/`. The Rust SPSC
queue variants live in `rust/implementations/bring/src/queues/spsc/`.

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

## Probes and benchmarks

```sh
cmake --preset clang-mold-release -DBRING_BUILD_BENCHMARKS=ON
cmake --build --preset clang-mold-release --parallel
./build/clang-mold-release/cpp/benchmarks/spsc_probe --items 1000000
./build/clang-mold-release/cpp/benchmarks/spsc_probe --batch 4 --threaded
```

For variable-length records, `spsc_byte_compare` compares the SPSC buffers with
Aeron and Quill when those adapters are available. `spmc_byte_compare`
compares the two broadcast buffers and optional Firedancer Tango. The broadcast
runner can compare light readers with readers calibrated to each implementation’s
writer instruction count plus one. [Broadcast benchmark instructions](docs/buffers/spmc/README.md#running-the-comparison)

The `spsc_probe` executable checks every word of every payload and drains every accepted item.
The default mode uses one thread for reproducible instruction profiling; it does
not measure coherence costs. `--threaded` exercises inter-thread transfer with
plain retries. Optional `--writer-cpu N --reader-cpu N` affinity settings fail
explicitly if unavailable. There is no pacing or simulated consumer work.

See [probe instructions and publication costs](docs/queues/spsc/README.md#assembly-and-probes).
The [broadcast harness](docs/benchmarks/BROADCAST_HARNESS.md) uses fixed message
counts, complete draining, full-payload checksums, explicit CPU affinity, and
manual elapsed timing. Separate validation builds check every delivery. The SPMC
cases cover two, four, and eight reclamation segments. The optional Disruptor
adapter uses the same workload. The Folly/BBQ SPSC comparisons use their own
consumption and waiting policies.

The [publication comparison](docs/benchmarks/SPSC_PUBLICATION_COMPARISON.md)
reviews those workloads and evaluates the two-tier publisher
against eight banks and a single-position control. `spsc_compare` and its
separate validation/diagnostic executable support matched geometry, independent
client work, bursts, payload sizes, and batch APIs. The Python runner preserves
shuffled repetitions and environment details.

The [scalar and MPMC comparison](docs/benchmarks/BLOCK_BOUNDED_COMPARISON.md)
includes a pinned `block-bounded-queue` competitor, one-subscriber broadcast,
and a two-producer, two-consumer work-sharing workload. The work-sharing
comparison also supports the native C++ Disruptor worker pool. Each runs
with zero and sixteen reader-side NOPs per delivery.

To build the imported C++ comparison executables, install Google Benchmark or
supply dependency checkouts. Existing sibling dependencies can be reused:

```sh
cmake --preset clang-mold-release -DBRING_BUILD_BENCHMARKS=ON \
  -DBRING_BUILD_COMPARISONS=ON \
  -DBRING_COMPARISON_DEPS_DIR="$PWD/../bring-benchmarks/contrib"
cmake --build --preset clang-mold-release --parallel
```

The comparison dependencies are documented in [the input versions](docs/benchmarks/VERSIONS.md).
Google Benchmark is required only for comparisons; missing Folly, BBQ, or
Disruptor headers disable their respective optional comparisons. Dependencies
are not downloaded by comparison configuration.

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
The [original broadcast byte-buffer prototype](cpp/implementations/include/bring/buffers/spmc/legacy/optimized_broadcast_buffer.hpp)
is kept for future work. Its [design notes](docs/queues/spmc/README.md#what-was-unsafe-in-the-earlier-experiments)
describe the reuse problems that prompted the current segment-pin protocol.

## Rust

```sh
cargo test --workspace
cargo test -p bring --features loom
cargo run --release -p bring-benchmarks-rust --bin benchmark_spsc -- \
  --items 1000000 --repetitions 1 --validate
```

The default Cargo member is the library. `--workspace` includes the benchmark
crate. The Rust benchmark compares a single publication cursor, a fine and a
coarse cursor, and an array of per-block cursors. All three Rust queues run in
threaded and same-thread cases alongside `rtrb`.

## Buck2

The optional Buck2 build covers C++ headers and smoke tests, plus the Rust library
and its ordinary integration tests. It uses the bundled prelude and the local
Clang/mold toolchain.

```sh
buck2 build //:bring //:rust-bring //cpp:header_smoke
buck2 run //:header_smoke
buck2 test //:rust-tests
```
