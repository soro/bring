# bring

C++23 and Rust queue experiments, tests, and benchmarks in one workspace.

## Layout

```text
cpp/
  implementations/include/bring/
    spsc_queue.hpp              # both SPSC variants; SpscQueue is the banked variant
    banked_spsc_queue.hpp       # up to eight publication banks
    two_tier_spsc_queue.hpp     # exact and completed-block publication cursors
    spmc_queue.hpp              # broadcast candidate with protected reader admission
    experimental/               # historical implementations and both masked MPMC variants
    optimized_*.hpp             # compatibility includes for the original headers
  tests/
  benchmarks/
    spsc_probe.cpp              # deterministic instruction / threaded transfer probe
    spsc_codegen.cpp            # stable entry points for assembly inspection
    comparisons/                # shared broadcast runner and historical comparisons
rust/
  implementations/bring/        # library crate: dual, single, and block-array experiments
  benchmarks/                   # comparative benchmark crate
docs/                          # design and historical measurement notes
```

The original C++ include names and Rust module names remain available. The Rust
implementation sources and their existing local edits were moved without rewriting
them. Benchmark sources were imported from the sibling `bring-benchmarks` checkout;
that checkout and its dependency repositories remain intact. New development can
use this workspace alone. External comparison dependencies are optional.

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
#include <bring/spsc_queue.hpp>

auto [writer, reader] = bring::BankedSpscQueue<int, 1024>::create();
if (writer.try_write(42)) {
    int value;
    if (reader.try_read(value)) {
        // use value
    }
}
```

Use `bring::TwoTierSpscQueue` with the same endpoint API to publish through
an exact cursor and a separate completed-block cursor. Both variants publish
each successful write immediately. See [the SPSC design and API](docs/spsc_queue.md)
for the publication stride, reclamation granularity, and callback lifetimes.

The [SPMC broadcast candidate](docs/spmc_queue.md) combines coarse/fine publication
with segment pins and protected registration. It includes the review of the older
experiments, the concurrency argument, API contracts, and assembly observations.

The [rotating MPMC queue](docs/rotating-mpmc/README.md) distributes each item
to one consumer. Its two claim cursors assign tickets, while per-endpoint
completion masks let workers discover several ready or reusable slots in one
scan. It publishes each item individually and handles ticket rollover internally.
The [original masked MPMC queue](docs/masked_mpmc_queue.md) uses the same
storage scheme and lets the application schedule a reset during a drain.

## Probes and benchmarks

```sh
cmake --preset clang-mold-release -DBRING_BUILD_BENCHMARKS=ON
cmake --build --preset clang-mold-release --parallel
./build/clang-mold-release/cpp/benchmarks/spsc_probe --items 1000000
./build/clang-mold-release/cpp/benchmarks/spsc_probe --batch 4 --threaded
```

The probe checks every word of every payload and drains every accepted item.
The default mode uses one thread for reproducible instruction profiling; it does
not measure coherence costs. `--threaded` exercises inter-thread transfer with
plain retries. Optional `--writer-cpu N --reader-cpu N` affinity settings fail
explicitly if unavailable. There is no pacing or simulated consumer work.

See [probe instructions and publication costs](docs/spsc_queue.md#assembly-and-probes).
The [broadcast harness](docs/benchmarks/BROADCAST_HARNESS.md) now uses fixed message
counts, complete draining, full-payload checksums, checked explicit affinity, and
manual elapsed timing. Separate validation builds check every delivery. It includes
the current SPMC candidate with two/four/eight segments and the historical
broadcast comparisons. The older Folly/BBQ/SPSC workloads retain their different
consumption and waiting policies and should not be compared directly.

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

## Rust

```sh
cargo test --workspace
cargo test -p bring --features loom
cargo run --release -p bring-benchmarks-rust --bin benchmark_spsc -- \
  --items 1000000 --repetitions 1 --validate
```

The default Cargo member is the library. `--workspace` includes the benchmark
crate. The Rust benchmark retains its original consumer-work and waiting options;
historical measurements live under `docs/benchmarks/`.

## Buck2

The optional Buck2 build covers C++ headers and smoke tests, plus the Rust library
and its ordinary integration tests. It uses the bundled prelude and the local
Clang/mold toolchain.

```sh
buck2 build //:bring //:rust-bring //cpp:header_smoke
buck2 run //:header_smoke
buck2 test //:rust-tests
```
