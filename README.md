# bring

C++23 and Rust queue experiments, tests, and benchmarks in one workspace.

## Layout

```text
cpp/
  implementations/include/bring/
    spsc_queue.hpp              # SPSC implementation with eight publication banks by default
    experimental/               # original C++ implementations, preserved
    optimized_*.hpp             # compatibility includes for the original headers
  tests/
  benchmarks/
    spsc_probe.cpp              # deterministic instruction / threaded transfer probe
    spsc_codegen.cpp            # stable entry points for assembly inspection
    comparisons/                # imported historical comparative benchmarks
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

auto [writer, reader] = bring::SpscQueue<int, 1024>::create();
if (writer.try_write(42)) {
    int value;
    if (reader.try_read(value)) {
        // use value
    }
}
```

See [the SPSC design and API](docs/spsc_queue.md) for callback lifetimes,
reclamation granularity, and banked publication. No new queue operation spins,
yields, sleeps, or executes a pause instruction.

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
Historical comparison workloads have different payload-consumption and waiting
policies; they are retained as experiments, not used to choose the new defaults.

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
