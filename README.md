# bring

`bring` is a private workspace for low-latency queue experiments in C++ and Rust.

## Layout

- `cpp/include/bring/`: public C++ headers
- `cpp/tests/`: C++ unit and smoke tests
- `rust/bring/`: Rust crate
- `docs/`: design notes

Comparative and performance benchmarks live in the separate `bring-benchmarks` project so this
repository stays focused on the library and its tests.

## C++

Configure, build, and run the test suite:

```sh
cmake --preset clang-mold-debug
cmake --build --preset clang-mold-debug
ctest --preset clang-mold-debug
```

The root CMake project forwards to `cpp/`, so the commands above continue to work from the
repository root.

## Rust

The Rust implementation lives in a Cargo workspace and uses Rust edition 2024, the newest stable
edition supported by the current toolchain.

```sh
cargo test --workspace
```

## Buck2

The Buck2 build is optional and currently mirrors the C++ public header target plus a small
smoke binary, and also builds the Rust crate.
It uses the bundled Buck2 prelude plus the local `toolchains//:cxx` toolchain, which expects
`/usr/bin/clang`, `/usr/bin/clang++`, and mold via `-fuse-ld=mold`.

```sh
buck2 build //:bring //:rust-bring //cpp:header_smoke
buck2 run //:header_smoke
buck2 test //:rust-tests
```

The Buck2 setup uses the open-source Buck2 prelude and the system C++ toolchain.
