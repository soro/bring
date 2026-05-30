# TODO

## C++ SPSC Read Safety

- The current C++ SPSC-style queue APIs return raw pointers from `poll()` and
  advance the reader position immediately. If the caller retains that pointer
  while continuing to poll, a later segment release can let the writer overwrite
  the pointed-to slot while the pointer is still in use.
- Replace or supplement raw-pointer `poll()` with a mechanically safe read-view
  API. The view should keep the reader position unadvanced while it is live and
  advance/release on destruction. A callback-based API would encode this most
  strongly in C++; an RAII view should at least assert against overlapping views
  in debug builds.
- Keep any raw-pointer polling API clearly marked as unsafe/contract-only if it
  remains for benchmarking or low-level use.
