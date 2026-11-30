# The Makefile supplies compile and verify using the configured Coq tools.
set -eu
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

expect_rejection() {
    category=$1
    printf '%s\n' "$2" > "$scratch/Rejected.v"
    compile -q -Q "$scratch" GateTest "$scratch/Rejected.v"
    if verify -Q "$scratch" GateTest GateTest.Rejected > "$scratch/report" 2>&1; then
        printf 'Proof gate accepted the negative control for %s.\n' "$category" >&2
        exit 1
    fi
    # A missing summary or an unrelated checker failure cannot pass the test.
    if ! grep -Fxq "    GateTest.Rejected.rejected" "$scratch/report" ||
       ! grep -Fxq "Expected an empty coqchk section for $category." "$scratch/report"; then
        cat "$scratch/report" >&2
        exit 1
    fi
}

expect_rejection 'Axioms' 'Axiom rejected : False.'
expect_rejection 'Constants/Inductives relying on type-in-type' \
    'Unset Universe Checking. Definition rejected : Type@{Set} := Type@{Set}.'
expect_rejection 'Constants/Inductives relying on unsafe (co)fixpoints' \
    'Unset Guard Checking. Fixpoint rejected (n : nat) {struct n} : False := rejected n.'
expect_rejection 'Inductives whose positivity is assumed' \
    'Unset Positivity Checking. Inductive rejected : Type := wrap : (rejected -> False) -> rejected.'
