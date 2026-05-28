# bring

`bring` is a header-only C++23 library for low-latency broadcast queue experiments.

## Layout

- `include/bring/`: public headers
- `tests/`: unit and smoke tests
- `docs/`: design notes

Comparative and performance benchmarks live in the separate `bring-benchmarks` project so this
repository stays focused on the library and its tests.

## CMake

Configure, build, and run the test suite:

```sh
cmake --preset clang-mold-debug
cmake --build --preset clang-mold-debug
ctest --preset clang-mold-debug
```

## Buck2

The Buck2 build is optional and mirrors the public header target plus a small smoke binary.
It uses the bundled Buck2 prelude plus the local `toolchains//:cxx` toolchain, which expects
`/usr/bin/clang`, `/usr/bin/clang++`, and mold via `-fuse-ld=mold`.

```sh
buck2 build //:bring //:header_smoke
buck2 run //:header_smoke
```

The Buck2 setup uses the open-source Buck2 prelude and the system C++ toolchain.
