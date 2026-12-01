# Bring C++ API reference

Bring is a header-only C++23 library. Add the headers to your application
through [CMake](#bring-cmake) or [Buck2](#bring-buck2). For one writer and one
reader, `SpscQueue` allocates the ring and returns both endpoints.

```cpp
#include <bring/spsc_queue.hpp>

int main() {
    auto [writer, reader] = bring::SpscQueue<int, 1024>::create();
    if (!writer.try_write(42)) return 1;

    int value;
    return reader.try_read(value) && value == 42 ? 0 : 1;
}
```

Each writer or reader belongs to one thread at a time. An idle
endpoint can move to another thread with external synchronization. Callbacks
must be nonthrowing. Keep borrowed values and spans inside their callback.
Let the callback or payload constructor return before operating on, moving, or
destroying its endpoint.

| Delivery | Payload | Queue or buffer |
| --- | --- | --- |
| One writer, one reader | Fixed-size values | bring::SpscQueue uses two-tier publication. Choose bring::BankedSpscQueue to rotate publication across cache lines. |
| One writer, one reader | Variable-length records | bring::SpscByteRing caches segment addresses in each endpoint. Choose bring::RecordBankedSpscByteRing to compute them on access. |
| One writer, every subscriber | Fixed-size values | bring::SpmcBroadcastQueue admits readers at the committed tail. |
| One writer, every subscriber | Variable-length records | bring::SpmcBroadcastByteRing publishes through each record's header. Choose bring::SizeWeightedSpmcByteRing for tightly packed records and size-weighted publication banks. |
| Multiple writers, one consumer per item | Fixed-size values | bring::MpmcQueue handles ticket rollover automatically. Choose bring::ManualResetMpmcQueue to schedule resets at quiescence. |

For byte records, include `<bring/spsc_byte_ring.hpp>` or
`<bring/spmc_broadcast_byte_ring.hpp>`. The defaults are aliases for
`CachedRecordBankedSpscByteRing` and `InlineHeaderSpmcByteRing`, respectively.

For typed queues, include `<bring/spsc_queue.hpp>` or `<bring/mpmc_queue.hpp>` for the defaults.
Use `<bring/banked_spsc_queue.hpp>` or `<bring/manual_reset_mpmc_queue.hpp>`
for the alternatives. When upgrading, rebuild all code that exchanges
`SpscQueue` endpoints because their concrete type changed. Select
`BankedSpscQueue` explicitly to retain the former policy. `TwoTierSpscQueue`,
`RotatingMaskedMpmcQueue`, and
`MaskedMpmcQueue` remain available under their original headers.

## Copying fixed-size values

`try_write` copy-constructs an item in the ring. `try_read` copy-assigns it
to an existing destination. An implicitly copied union copies its entire
object representation. When a union subobject overlaps a neighboring member,
use `try_emplace` to construct from its active member or `try_consume` to
copy that member out explicitly.

For `write_batch`, supply a contiguous span of live, initialized objects
whose storage is disjoint from the ring. Keep the source bytes stable
throughout the call. This operation excludes base subobjects and members
declared `[[no_unique_address]]`, even for a one-element span.

<a id="bring-cmake"></a>

## Use with CMake

The `cpp/` directory is a standalone C++23 header-only package. From that
directory, install the headers, CMake package, and licenses into your prefix.

```sh
cmake -S . -B build -DBRING_BUILD_TESTS=OFF -DCMAKE_INSTALL_PREFIX="$HOME/.local"
cmake --install build
```

Configure your application with `-DCMAKE_PREFIX_PATH="$HOME/.local"` and
link the imported target to your executable.

```cmake
find_package(bring CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE bring::bring)
```

You can also vendor this directory in a CMake project. Use
`add_subdirectory(vendor/bring EXCLUDE_FROM_ALL)` in place of `find_package`
and link the same target. It supplies the include path and the C++23 compile
requirement. `EXCLUDE_FROM_ALL` keeps Bring's installation rules out of your
application's install. Bring's unit tests are opt-in in a parent project.

To fetch Bring as a private dependency, set `BRING_REVISION` to the Git
commit you want to build. Select the C++ package and exclude its directory
from your application's install.

```cmake
include(FetchContent)
FetchContent_Declare(bring
  GIT_REPOSITORY https://github.com/soro/bring.git
  GIT_TAG "${BRING_REVISION}"
  SOURCE_SUBDIR cpp)
FetchContent_MakeAvailable(bring)
set_property(DIRECTORY "${bring_SOURCE_DIR}/cpp" PROPERTY EXCLUDE_FROM_ALL TRUE)
target_link_libraries(my_app PRIVATE bring::bring)
```

Use the same `NDEBUG` setting across translation units that include Bring
headers so their inline definitions agree.

## Run the C++ tests

From the root of a full checkout, use the Clang and mold presets. Substitute
`clang-mold-release` in all three commands to test an optimized build.

```sh
cmake --preset clang-mold-debug
cmake --build --preset clang-mold-debug --parallel
ctest --preset clang-mold-debug
```

From the standalone C++ package, use `cmake -S . -B build`,
`cmake --build build`, and `ctest --test-dir build --output-on-failure`.
Standalone builds enable the tests by default. A parent project using CTest
can enable them with `BRING_BUILD_TESTS=ON`. Setting `BUILD_TESTING=OFF`
disables the tests in either configuration.

## Build the reference

With CMake and Doxygen installed, run these commands from the C++ package directory.

```sh
cmake -S . -B build/cpp-docs -DBRING_BUILD_DOCS=ON -DBRING_BUILD_TESTS=OFF
cmake --build build/cpp-docs --target bring-docs
```

Open `build/cpp-docs/docs/html/index.html` and select a type above for its
factory and endpoint operations.

<a id="bring-buck2"></a>

## Buck2

Vendor the C++ package from `cpp/` under `third_party/bring/` in your
Buck2 project. Its `BUCK` file exports the headers in `include/`. Add the
library to your C++ target and select C++23 or later in that target or its
toolchain. For example, a Clang project can use this target.

```python
cxx_binary(
    name = "client",
    srcs = ["main.cpp"],
    compiler_flags = ["-std=c++23"],
    deps = ["//third_party/bring:bring"],
)
```

Use `#include <bring/spsc_queue.hpp>` in `main.cpp` and run
`buck2 run //:client`. For a full Bring checkout under `third_party/bring/`,
use `//third_party/bring/cpp:bring` as the dependency. The consuming
workspace supplies its own C++ toolchain and the prelude's Python bootstrap
tool. The package check in `tests/test-buck-package` builds a separate
client with only those toolchains registered.

From the root of a full Bring checkout, `buck2 build //cpp:bring` builds
the library and `buck2 run //:header_smoke` compiles and runs a client.
The library also has the root alias `//:bring`.
