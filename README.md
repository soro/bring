# bring

C++23 ring queues for single-consumer transfer, broadcast, and multi-consumer
work sharing. The Rust workspace contains a separate family of SPSC experiments.

## Layout

```text
cpp/
  implementations/include/bring/
    spsc_queue.hpp              # both SPSC variants; SpscQueue is the banked variant
    banked_spsc_queue.hpp       # up to eight publication banks
    two_tier_spsc_queue.hpp     # exact and completed-block publication cursors
    spmc_queue.hpp              # broadcast to every subscribed reader
    spmc_byte_ring.hpp          # two-tier and record-banked variable-length broadcast
    masked_mpmc_queue.hpp       # work sharing with a caller-scheduled reset
    rotating_masked_mpmc_queue.hpp  # work sharing with automatic ticket rollover
    experimental/record_banked_spsc_byte_ring.hpp  # variable-length SPSC records
    experimental/optimized_broadcast_buffer.hpp  # variable-length byte ring
  tests/
  benchmarks/
    spsc_probe.cpp              # deterministic instruction / threaded transfer probe
    spsc_codegen.cpp            # stable entry points for assembly inspection
    comparisons/                # shared broadcast runner and external comparisons
rust/
  implementations/bring/        # library crate: dual, single, and block-array experiments
  benchmarks/                   # comparative benchmark crate
docs/                          # design and historical measurement notes
```

Git commit `93763ed` preserves the retired C++ queue experiments, their headers,
tests, and benchmark adapters. To reproduce an older comparison in a separate
directory, run `git worktree add --detach ../bring-archive 93763ed`.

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

The [SPMC broadcast queue](docs/spmc_queue.md) combines coarse and fine publication
with segment pins. Readers can subscribe while the writer is active. Each
subscriber receives every item published after its registration point.

The [rotating MPMC queue](docs/rotating-mpmc/README.md) distributes each item
to one consumer. Its two claim cursors assign tickets, while per-endpoint
completion masks let workers discover several ready or reusable slots in one
scan. It publishes each item individually and handles ticket rollover internally.
The [masked MPMC queue with explicit reset](docs/masked_mpmc_queue.md) uses the same
storage scheme and lets the application schedule a reset during a drain.
When migrating from the experimental headers, drop `experimental/` from both
include paths and use `bring::MaskedMpmcQueue` or `bring::RotatingMaskedMpmcQueue`.

The [record-banked SPSC byte ring](docs/record_banked_spsc_byte_ring.md) lets one
writer and one reader work directly in variable-length frames. It rotates the
publication cache line after a group of records, regardless of their lengths.

The [SPMC byte rings](docs/spmc_byte_ring.md) broadcast variable-length records
to independent readers that can join at the live tail. Both use one contiguous
byte arena and segment pins. One publishes through a fine and a coarse cursor,
the other rotates publication across banks by record number. See the
[Firedancer Tango comparison](docs/benchmarks/results/2026-11-21-spmc-byte-tango/README.md)
for throughput and memory use and the
[reader-padding and publication experiments](docs/benchmarks/results/2026-11-21-spmc-byte-large-records/README.md)
for results with each reader matched to its own writer. The
[publication comparison](docs/benchmarks/results/2026-11-21-spmc-byte-publication/README.md)
also evaluates offset banking, an in-bank segment seal and inline frame headers.
The earlier
[broadcast byte-ring prototype](cpp/implementations/include/bring/experimental/optimized_broadcast_buffer.hpp)
is retained with its [design notes](docs/spmc_queue.md#what-was-unsafe-in-the-earlier-experiments).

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
