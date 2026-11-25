# Bring C++ API reference

Use the queue or ring's static `create()` factory to allocate storage and obtain
the endpoints. Each writer or reader belongs to one thread at a time. An idle
endpoint can move to another thread with external synchronization. Callbacks
must be nonthrowing. Keep borrowed values and spans inside their callback.
Let the callback or payload constructor return before operating on, moving, or
destroying its endpoint.

| Delivery | Payload | Queue or buffer |
| --- | --- | --- |
| One writer, one reader | Fixed-size values | bring::SpscQueue selects bring::BankedSpscQueue. Choose bring::TwoTierSpscQueue for separate exact and completed-block cursors. |
| One writer, one reader | Variable-length records | bring::RecordBankedSpscByteRing computes segment addresses. bring::CachedRecordBankedSpscByteRing caches them in each endpoint. |
| One writer, every subscriber | Fixed-size values | bring::SpmcBroadcastQueue admits readers at the committed tail. |
| One writer, every subscriber | Variable-length records | bring::SizeWeightedSpmcByteRing packs records and publishes byte ends. bring::InlineHeaderSpmcByteRing publishes through each record's header. |
| Multiple writers, one consumer per item | Fixed-size values | bring::RotatingMaskedMpmcQueue handles ticket rollover automatically. bring::MaskedMpmcQueue supports a caller-scheduled reset when quiescent. |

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

## Build the reference

With CMake and Doxygen installed, run these commands from the repository root.

```sh
cmake -S cpp -B build/cpp-docs -DBRING_BUILD_DOCS=ON -DBRING_BUILD_TESTS=OFF
cmake --build build/cpp-docs --target bring-docs
```

Open `build/cpp-docs/docs/html/index.html` and select a type above for its
factory and endpoint operations.
