# Bring for Rust

Bring provides bounded SPSC queues, SPMC broadcast queues, MPMC work queues,
and variable-length byte buffers. Use `bring-queues` as the package name in
`Cargo.toml` and `bring` in Rust imports such as `use bring::queues::spsc::SpscQueue;`.
Move each endpoint to its worker. See the
[project guide](https://github.com/soro/bring) for examples and design notes.

## API reference

Build and open the searchable reference from the workspace root or this directory.

```sh
cargo doc -p bring-queues --no-deps --open
```

Omit `--open` to generate the files without launching a browser. Cargo writes
the crate's landing page to `target/doc/bring/index.html` in the workspace.
Start with `queues` for fixed-size values or `buffers` for variable-length
records. Run `cargo test -p bring-queues --doc` to check the examples in the reference.

## Naming configured endpoints

Use `ReaderOf<R>` and `WriterOf<R>` when a worker needs to name an endpoint
of a configured ring. The SPSC byte rings accept an optional
`RecordBanking<RECORDS_PER_BANK, BANKS>` policy. The default selects a new
bank every eight records and cycles through eight banks per segment.

```rust
use bring::{ReaderOf, WriterOf};
use bring::buffers::spsc::{CachedRecordBankedSpscByteRing, RecordBanking};

type Feed = CachedRecordBankedSpscByteRing<65536, 4, RecordBanking<4, 8>>;

struct Receiver {
    input: ReaderOf<Feed>,
}

fn connect() -> (WriterOf<Feed>, Receiver) {
    let (writer, input) = Feed::create();
    (writer, Receiver { input })
}
```

## Loom model tests

The `loom` feature selects Loom atomics and shared ownership for the typed SPSC
and SPMC queues. Construct and use these queues inside a Loom model when the
feature is enabled. Ordinary application code can panic when it creates a
queue outside a model.

Cargo combines features requested for the same dependency. Another crate can
enable `bring-queues/loom` for the entire application even when the application
requests Bring's default features. Keep Loom in a separate test invocation.
Use `cargo tree -e features -i bring-queues` in an application to see which dependency
enabled it.

```sh
cargo test -p bring-queues
cargo test -p bring-queues --features loom --test typed_spsc_loom --test typed_spmc_loom
```

## License

You may use Bring under either the [MIT License](LICENSE-MIT) or the
[Apache License, Version 2.0](LICENSE-APACHE).
