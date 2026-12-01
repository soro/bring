#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

"${MOJO:-mojo}" run -I . conda.recipe/test_installed.mojo

for test in test_spsc_queue test_spsc_buffer test_spmc_broadcast_queue test_spmc_buffers test_mpmc; do
    "${MOJO:-mojo}" run -I . "tests/$test.mojo"
done

"${CC:-cc}" -std=c11 -pthread -c tests/workers.c -o "$work/workers.o"
for test in test_typed_slots test_spsc_threads test_spmc_threads test_mpmc_threads; do
    "${MOJO:-mojo}" build -I . -Xlinker "$work/workers.o" -Xlinker -lpthread \
        "tests/$test.mojo" -o "$work/$test"
    "$work/$test"
done

expect_rejection() {
    if "${MOJO:-mojo}" build -I . "tests/rejected/$1.mojo" -o "$work/probe" >"$work/log" 2>&1; then
        echo "compiler accepted $1" >&2
        exit 1
    fi
    if ! grep -Fq "$2" "$work/log"; then
        cat "$work/log" >&2
        exit 1
    fi
}
expect_rejection retain_payload 'cannot implicitly convert'
expect_rejection retain_spsc_batch 'cannot implicitly convert'
expect_rejection reenter_writer 'aliasing values'
expect_rejection copy_subscriber "value has no attribute 'copy'"
expect_rejection raise_after_claim "value passed to 'make' cannot be converted"
expect_rejection use_after_unsubscribe "use of uninitialized value 'reader'"
expect_rejection retain_fill_slot "cannot implicitly convert 'Pointer[Int, origin_of(slot)]'"
expect_rejection retain_read_slot "cannot implicitly convert 'Pointer[Int, o]'"
expect_rejection reenter_fill_slot "aliasing values passed mutably"
expect_rejection raise_during_fill_slot "value passed to 'fill' cannot be converted"
expect_rejection mutate_read_slot "value passed to 'inspect' cannot be converted"
expect_rejection fill_slot_without_default "conforms_to(T, Defaultable)"
