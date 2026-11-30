# Building the SPSC proofs

The proofs use Coq 8.16.1 and the iRC11 libraries shipped with the PLDI 2024 artifact for *A Proof Recipe for Linearizability in Relaxed Memory Separation Logic*. The authors provide a Linux x86-64 image containing the compiler, the pinned Iris dependencies, and the compiled libraries. [Published artifact](https://doi.org/10.5281/zenodo.10933398)

## Check a fresh checkout with Docker

Download the image archive once (996 MB). Its SHA-256 is `3e1b388832a48a1fd389b55e6b72b10607463e7006a4d947f94001a89668b109`.

```sh
curl -fL -o artifact.tar.gz https://zenodo.org/api/records/10933398/files/artifact.tar.gz/content
openssl dgst -sha256 artifact.tar.gz
docker load -i artifact.tar.gz
```

From the root of the bring checkout, run the following command. It locks the mounted proof directory, copies the sources into the container, and checks a clean build. The published image includes `flock`, `prlimit`, and GNU `timeout`.

```sh
docker run --rm --platform linux/amd64 --memory=2g --memory-swap=2g \
  --mount "type=bind,source=$PWD/proofs,target=/src,readonly" \
  --entrypoint /usr/bin/flock artifact:latest -x /src /bin/sh -ec '
    eval "$(opam env --switch=/artifact --set-switch --shell=sh)"
    cp -R /src /tmp/bring-proofs
    make -C /tmp/bring-proofs clean
    make -C /tmp/bring-proofs IRC11=/artifact check
  '
```

## Develop in a local Coq switch

For a source build, download the matching source archive. Its SHA-256 is `f0e12ab312eb9bcff5e17ae608cce3e1ec3aae1d8de53327f32736a48102e647`.

```sh
curl -fL -o pldi24-36-artifact.zip https://zenodo.org/api/records/10933398/files/pldi24-36-artifact.zip/content
openssl dgst -sha256 pldi24-36-artifact.zip
unzip pldi24-36-artifact.zip
```

Follow the opam setup in the archive's `README.md`. The published image uses OCaml 4.13.1. The pinned Iris package supplies `iris.base_logic.lib.mono_nat`. With that switch active, build the following artifact targets in `pldi24-36-artifact`. This Linux recipe applies bring's limits to each Coq invocation during the source build.

```sh
checker=/absolute/path/to/bring/proofs/limit-checker
"$checker" make Makefile.coq
make -f Makefile.coq COQC="\"$checker\" coqc" COQDEP="\"$checker\" coqdep" \
  COQTOP="\"$checker\" coqtop" COQNATIVE="\"$checker\" coqnative" \
  orc11/progress.vo gpfsl/logic/proofmode.vo gpfsl/logic/lifting.vo gpfsl/logic/subj_invariants.vo \
  gpfsl/gps/surface_iSP.vo gpfsl/gps/protocols.vo gpfsl/gps/escrows.vo \
  gpfsl-examples/uniq_token.vo gpfsl-examples/nat_tokens.vo
```

From the bring root, point `IRC11` at that directory. If its logical libraries are already installed in the active switch, omit `IRC11`.

```sh
export IRC11=/absolute/path/to/pldi24-36-artifact
make -C proofs
make -C proofs check
```

`make` compiles the modules under `Bring.SPSC`. `make check` also runs `coqchk` recursively on their compiled proof terms and imports, and prints its context summary. The checker must succeed and explicitly report empty lists for axioms, type-in-type, unsafe recursive or corecursive definitions, and inductives with assumed positivity. A missing section fails the check. The target tests each category with a separate temporary module and requires the gate to reject it for the expected reason. Run `make -C proofs clean` before changing the compiler or dependency checkout.

If your checkout has the extracted Linux toolchain in `build/irc11-pldi24`, select it for one invocation from the bring root.

```sh
PATH="$PWD/build/irc11-pldi24/bin:$PATH" \
  make -C proofs IRC11="$PWD/build/irc11-pldi24/artifact" check
```

## Linux resource limits

The Linux Makefile runs `coqdep`, `coqc`, and `coqchk` through `limit-checker`. It takes an exclusive `flock` on the proof directory so one checker runs at a time per checkout, including across separate Make invocations. Each process inherits hard and soft `RLIMIT_AS` limits of 2 GiB of virtual address space. The five-minute timeout starts when the command acquires the lock. GNU `timeout` sends `TERM` on expiry and `KILL` five seconds later if needed. Set `PROOF_AS_MIB` in MiB or `PROOF_TIMEOUT` as a GNU timeout duration to override either default. [Linux wrapper](limit-checker)

For a direct `coqtop` session, use the same wrapper. With the toolchain on `PATH` and `IRC11` set to the compiled artifact directory, run this from the bring root. The session holds the lock until it exits.

```sh
cd proofs
./limit-checker coqtop -Q spsc Bring.SPSC \
  -Q "$IRC11/orc11" orc11 -Q "$IRC11/gpfsl" gpfsl \
  -Q "$IRC11/gpfsl-examples" gpfsl.examples
```
