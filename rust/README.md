# Bring for Rust

Bring provides bounded SPSC queues, SPMC broadcast queues, MPMC work queues,
and variable-length byte buffers. The crate requires Rust 1.88 or later.
Add the Rust package from a local checkout to your application's `Cargo.toml`.

```toml
[dependencies]
bring-queues = { path = "vendor/bring/rust" }
```

Adjust the path to the directory containing the package's `Cargo.toml`. That
directory can also be vendored on its own. For a Git dependency, set `git`
to the repository URL and `rev` to the desired commit. Cargo finds
`bring-queues` in the workspace. Import the library as `bring`. For one writer
and one reader, put this example in your application's `src/main.rs` and run
`cargo run`.

```rust
use bring::queues::spsc::SpscQueue;

fn main() {
    let (mut writer, mut reader) = SpscQueue::<u64, 1024>::create();
    assert_eq!(writer.try_push(42), Ok(()));
    assert_eq!(reader.try_pop(), Some(42));
}
```

Move each endpoint to its worker for concurrent use. The fixed-size queues
accept `Copy` payloads. Broadcast payloads also require `Send + Sync` because
subscribers can borrow the same item concurrently. See the
[project guide](https://github.com/soro/bring) for the queue selection table
and algorithm descriptions.

Run `cargo package -p bring-queues` to build the distributable `.crate` and
verify that it compiles from the packaged files.

`queues::spsc::SpscQueue` selects two-tier publication. To keep the earlier
banked policy or use its `BankedWriter` and `BankedReader` endpoint types,
select `BankedSpscQueue` explicitly. `queues::mpmc::MpmcQueue` rotates
automatically. Choose `ManualResetMpmcQueue` to schedule resets at
quiescence. The explicit `TwoTierSpscQueue`, `RotatingMaskedMpmcQueue`,
and `MaskedMpmcQueue` names remain available.

For byte records, use `buffers::spsc::SpscByteRing` for one reader. Its
`CachedRecordBankedSpscByteRing` policy caches the current segment addresses.
Choose `RecordBankedSpscByteRing` to compute those addresses on access.
For broadcast, `buffers::spmc::SpmcBroadcastByteRing` uses the
`InlineHeaderSpmcByteRing` policy. Choose `SizeWeightedSpmcByteRing` for
packed records with banked publication.

The MPMC module requires a target with 64-bit atomics. Its writer takes an
already constructed value and its reader returns an owned value. User code can
unwind during construction or processing without abandoning a claimed ticket.

On typed SPSC and broadcast readers, `try_consume(|item| ...)` returns the
callback's result in `Some`. An empty read returns `None` and skips the
callback. When migrating a Boolean check on the broadcast reader,
use `reader.try_consume(consume).is_some()` to test whether it delivered an item.

## API reference

Build and open the searchable reference from the workspace root or this directory.

```sh
cargo doc -p bring-queues --no-deps --open
```

Omit `--open` to generate the files without launching a browser. Cargo writes
the crate's landing page to `target/doc/bring/index.html` in the workspace.
Start with `queues` for fixed-size values or `buffers` for variable-length
records. The `Writer::push_slice` example in `queues::spsc` shows how to keep
the unwritten suffix of a batch. The `buffers::spmc` example checks the maximum
record size before retrying a write. The broadcast byte-ring aliases link to
their common factory and endpoint method signatures.

Run `cargo test -p bring-queues --doc` to check the examples. To check for
missing public documentation and broken API links, build the reference with
`RUSTDOCFLAGS="-D missing_docs -D rustdoc::broken_intra_doc_links" cargo doc -p bring-queues --no-deps`.

## Naming configured endpoints

Use `ReaderOf<R>` and `WriterOf<R>` when a worker needs to name an endpoint
of a configured ring. The SPSC byte rings accept an optional
`RecordBanking<RECORDS_PER_BANK, BANKS>` policy. The default selects a new
bank every eight records and cycles through eight banks per segment.

```rust
use bring::{ReaderOf, WriterOf};
use bring::buffers::spsc::{RecordBanking, SpscByteRing};

type Feed = SpscByteRing<65536, 4, RecordBanking<4, 8>>;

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

To browse the model build's API, run `cargo doc -p bring-queues --features loom --open`.
This also generates the `tracing` reference, so links from its blanket
implementations lead to the local documentation for its default subscriber.

## Buck2

From the root of a full Bring checkout, run `buck2 build //:rust-bring`
to build the library and `buck2 test //:rust-tests` to run the ordinary
integration tests. Use Cargo for the Loom tests above.

## License

You may use Bring under either the [MIT License](LICENSE-MIT) or the
[Apache License, Version 2.0](LICENSE-APACHE).
