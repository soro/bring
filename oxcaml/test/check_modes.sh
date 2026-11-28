#!/bin/sh
set -eu
compiler=$1
include_dir=$(dirname "$2")

typecheck() {
    "$compiler" -extension-universe beta -alert -do_not_spawn_domains -I "$include_dir" -i "$1"
}

# Verify the real public API and compiler flags before expecting any failures.
typecheck modes/allowed.ml > /dev/null
for source in modes/reject_*.ml; do
    if diagnostic=$(typecheck "$source" 2>&1); then
        echo "Unexpectedly accepted $source" >&2
        exit 1
    fi
    case "$diagnostic" in
        *contended*|*portable*|*escape*|*"local to"*|*"mode local"*|*yielding*) ;;
        *) printf 'Unexpected diagnostic for %s\n%s\n' "$source" "$diagnostic" >&2; exit 1 ;;
    esac
done

# The generated adapter must enforce shareability on the complete inline
# payload even when one of its fields is hidden behind a named record type.
if diagnostic=$(typecheck bad_inline.ml 2>&1); then
    echo "Unexpectedly accepted an inline record with a mutable reference" >&2
    exit 1
fi
case "$diagnostic" in
    *"must be a subkind of"*"portable contended"*) ;;
    *) printf 'Unexpected inline payload diagnostic\n%s\n' "$diagnostic" >&2; exit 1 ;;
esac

# Compile as an external client to verify that sealing actually hides the
# storage type and prevents passing the public reader to the protocol bridge.
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
for name in payloads raw_messages; do
    "$compiler" -extension-universe beta -I "$include_dir" -I "$tmp" \
        -c -o "$tmp/$name.cmo" "$name.ml"
done
if diagnostic=$("$compiler" -extension-universe beta -I "$include_dir" -I "$tmp" \
        -i modes/hidden_slots.ml 2>&1); then
    echo "The generated reader exposed its storage" >&2
    exit 1
fi
case "$diagnostic" in
    *Raw_messages.Spsc.reader*For_generated.reader*) ;;
    *) printf 'Unexpected reader-storage diagnostic\n%s\n' "$diagnostic" >&2; exit 1 ;;
esac
