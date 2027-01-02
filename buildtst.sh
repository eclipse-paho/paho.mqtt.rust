#!/bin/bash
#
# Builds and tests the Paho MQTT Rust v2 workspace the way the CI does, across
# the feature sets and toolchains it checks. Run before opening a pull request.
#
# Usage: ./buildtst.sh [options]
#
#   --no-msrv        Skip the MSRV toolchain (stable only)
#   --no-fips        Skip the `fips` feature sets (they need CMake and Go, and
#                    the FIPS module is slow to build)
#   --no-musl        Skip the static builds for x86_64-unknown-linux-musl
#   --integration    Also run tests/integration.rs (needs a Mosquitto broker:
#                    mosquitto -c tests/broker/mosquitto.conf)
#   --fuzz           Also run each fuzz target briefly (needs nightly + cargo-fuzz)
#   --bench          Also run the codec benchmarks (they are always compiled)
#
# The MSRV is read from Cargo.toml. Steps that need a tool or target that is
# not installed are skipped with a notice rather than failing.
#
# A rustls feature (`tls`, `smol-tls`) needs a crypto provider feature with it
# (`aws-lc`, `ring`, or `fips`) whenever the default features are off, so every
# rustls feature set below names one. See doc/build_features.md.

set -u

NO_MSRV=0
NO_FIPS=0
NO_MUSL=0
INTEGRATION=0
FUZZ=0
BENCH=0
for arg in "$@"; do
    case "$arg" in
        --no-msrv)     NO_MSRV=1 ;;
        --no-fips)     NO_FIPS=1 ;;
        --integration) INTEGRATION=1 ;;
        --fuzz)        FUZZ=1 ;;
        --bench)       BENCH=1 ;;
        --no-musl)     NO_MUSL=1 ;;
        -h|--help)     sed -n '2,22p' "$0"; exit 0 ;;
        *) echo "unknown option: $arg" >&2; exit 2 ;;
    esac
done

# Feature sets for the main crate, each built with --no-default-features: a
# superset of those in .github/workflows/rust.yml. Each backend on its own,
# then with TLS and WebSocket on each rustls provider, and the OpenSSL backend.
FEATURE_SETS=(
    "tokio"
    "tokio,tls,websocket,serde,aws-lc"
    "tokio,tls,websocket,ring"
    "tokio,tls,encrypted-keys,aws-lc"
    "openssl,websocket"
    "openssl,websocket,serde"
    "smol"
    "smol,smol-tls,smol-websocket,serde,aws-lc"
    "smol,smol-tls,smol-websocket,ring"
)

# The FIPS provider, built only when CMake and Go are installed.
FIPS_FEATURE_SETS=(
    "tokio,tls,websocket,fips"
    "smol,smol-tls,smol-websocket,fips"
)

# Fully static builds, one per TLS stack and rustls provider. Plain `openssl`
# is left out: it links the system's OpenSSL, which is built for glibc.
MUSL_TARGET="x86_64-unknown-linux-musl"
MUSL_FEATURE_SETS=(
    "tokio,tls,websocket,aws-lc"
    "tokio,tls,websocket,ring"
    "smol,smol-tls,smol-websocket,ring"
    "openssl-vendored,websocket"
)
MUSL_FIPS_FEATURE_SETS=(
    "tokio,tls,websocket,fips"
)

# A bare-metal target with no std at all, to prove the codec's no_std claim.
NOSTD_TARGET="riscv32imac-unknown-none-elf"

# Extract MSRV from Cargo.toml and ensure it's the full version triplet.
get_crate_msrv() {
    MSRV=$(awk -F'"' '/^rust-version/ { print $2 }' Cargo.toml)
    local N_DOT
    N_DOT=$(echo "${MSRV}" | grep -o "\." | wc -l | xargs)
    [[ ${N_DOT} == 1 ]] && MSRV="${MSRV}".0
}

step() { printf "\n==> %s\n" "$*"; }
run()  { echo "    $*"; "$@" || { printf "\n*** FAILED: %s\n" "$*"; exit 1; }; }
skip() { printf "    (skipped: %s)\n" "$*"; }

have_toolchain() { rustup run "$1" rustc --version >/dev/null 2>&1; }

# ---------------------------------------------------------------------------

step "Format check (rustfmt)"
run cargo fmt --all --check

get_crate_msrv
TOOLCHAINS=(stable)
if [[ ${NO_MSRV} == 0 ]]; then
    if have_toolchain "${MSRV}"; then
        TOOLCHAINS+=("${MSRV}")
    else
        skip "MSRV toolchain ${MSRV} not installed (rustup toolchain install ${MSRV})"
    fi
fi
printf "\nToolchains: %s\n" "${TOOLCHAINS[*]}"

if [[ ${NO_FIPS} == 0 ]]; then
    if command -v cmake >/dev/null && command -v go >/dev/null; then
        FEATURE_SETS+=("${FIPS_FEATURE_SETS[@]}")
    else
        skip "fips feature sets: need CMake and Go to build the FIPS module"
    fi
fi
printf "Feature sets:\n"
printf "    %s\n" "${FEATURE_SETS[@]}"

# ---- Main crate: the default features -------------------------------------

# What a plain `paho-mqtt = "2"` dependency gets: tokio, and aws-lc, which does
# nothing until a rustls feature is turned on.
for VER in "${TOOLCHAINS[@]}"; do
    step "Check and unit tests [default features] on ${VER}"
    run cargo "+${VER}" check --workspace --all-targets
    run cargo "+${VER}" test --workspace --lib --no-fail-fast
done

# ---- Main crate: check + unit tests per feature set and toolchain ----------

for VER in "${TOOLCHAINS[@]}"; do
    for FEATURES in "${FEATURE_SETS[@]}"; do
        step "Check [${FEATURES}] on ${VER}"
        run cargo "+${VER}" check --workspace --no-default-features --features "${FEATURES}" --all-targets
        step "Unit tests [${FEATURES}] on ${VER}"
        run cargo "+${VER}" test --workspace --lib --no-default-features --features "${FEATURES}" --no-fail-fast
        run cargo "+${VER}" test --workspace --doc --no-default-features --features "${FEATURES}" --no-fail-fast
    done
done

# ---- Clippy on the MSRV (or stable if MSRV is skipped) ---------------------

CLIPPY_VER="${TOOLCHAINS[${#TOOLCHAINS[@]}-1]}"
for FEATURES in "${FEATURE_SETS[@]}"; do
    step "Clippy [${FEATURES}] on ${CLIPPY_VER}"
    run cargo "+${CLIPPY_VER}" clippy --workspace --no-deps --all-targets --no-default-features --features "${FEATURES}" -- -D warnings
done

# ---- Docs ------------------------------------------------------------------

# Not --all-features: that would enable both runtime backends at once, which
# the crate root refuses with a compile_error!. One pass per feature set, so a
# doc link that only resolves under some features is still caught.
for FEATURES in "${FEATURE_SETS[@]}"; do
    step "Docs [${FEATURES}] (warnings are errors)"
    RUSTDOCFLAGS="-D warnings" run cargo doc --workspace --no-deps --no-default-features --features "${FEATURES}"
done

# ---- No runtime backend ----------------------------------------------------

# Without `tokio` or `smol` there is no client, but everything that does not
# need one must still build: the codec re-exports, messages, properties, topic
# matching, tokens, the response and options types, persistence.
step "No-runtime build, tests and clippy"
run cargo check --no-default-features --all-targets
run cargo check --no-default-features --features serde --all-targets
run cargo test --no-default-features --no-fail-fast
run cargo clippy --no-deps --all-targets --no-default-features -- -D warnings

# ---- Feature combinations the crate refuses --------------------------------

# Each of these is a compile_error! in lib.rs, so that a build can't silently
# pick a backend or a provider, or leave one out.
step "Refused feature combinations are compile errors"
REFUSED_SETS=(
    "tokio,smol"           # two runtime backends
    "tokio,tls"            # rustls with no crypto provider
    "smol,smol-tls"        # the same, on smol
    "tokio,tls,fips,ring"  # two providers, one of them FIPS
    "tokio,fips"           # fips with no rustls feature to apply to
)
for FEATURES in "${REFUSED_SETS[@]}"; do
    if cargo check --no-default-features --features "${FEATURES}" >/dev/null 2>&1; then
        printf "\n*** FAILED: [%s] should not build\n" "${FEATURES}"
        exit 1
    fi
    echo "    cargo check --no-default-features --features ${FEATURES}  (correctly refused)"
done

# ---- Command-line tools ----------------------------------------------------

# `utils` builds paho_dump_store, which needs no runtime backend.
step "Command-line tools (utils)"
run cargo check --no-default-features --features utils --all-targets
run cargo clippy --no-deps --all-targets --no-default-features --features utils -- -D warnings

# ---- Static builds with musl -----------------------------------------------

# Each example must come out with no shared libraries at all, and the unit
# tests run as a static musl binary too, OpenSSL's trust store included.
if [[ ${NO_MUSL} == 0 ]]; then
    if ! rustup target list --installed | grep -q "^${MUSL_TARGET}$"; then
        step "Static musl builds"
        skip "target not installed (rustup target add ${MUSL_TARGET})"
    elif ! command -v musl-gcc >/dev/null; then
        step "Static musl builds"
        skip "no musl C compiler (on Debian or Ubuntu: apt install musl-tools)"
    else
        SETS=("${MUSL_FEATURE_SETS[@]}")
        # musl-gcc leaves out the kernel headers, which the FIPS module
        # includes; add only those, as doc/build_features.md shows.
        if [[ ${NO_FIPS} == 0 ]] && command -v cmake >/dev/null && command -v go >/dev/null; then
            SETS+=("${MUSL_FIPS_FEATURE_SETS[@]}")
            MUSL_HEADERS=$(mktemp -d)
            trap 'rm -rf "${MUSL_HEADERS}"' EXIT
            ln -s /usr/include/linux /usr/include/asm-generic "${MUSL_HEADERS}/"
            ln -s /usr/include/x86_64-linux-gnu/asm "${MUSL_HEADERS}/asm"
            export CFLAGS_x86_64_unknown_linux_musl="-idirafter ${MUSL_HEADERS}"
        fi
        for FEATURES in "${SETS[@]}"; do
            step "Static musl build and unit tests [${FEATURES}]"
            run cargo build --target "${MUSL_TARGET}" --no-default-features --features "${FEATURES}" --examples
            for BIN in target/"${MUSL_TARGET}"/debug/examples/*; do
                [[ -f "${BIN}" && -x "${BIN}" ]] || continue
                if ! file -b "${BIN}" | grep -qE 'static(-pie|ally) linked'; then
                    printf "\n*** FAILED: not statically linked: %s\n" "${BIN}"
                    exit 1
                fi
            done
            echo "    (every example is statically linked)"
            run cargo test --lib --target "${MUSL_TARGET}" --no-default-features --features "${FEATURES}" --no-fail-fast
        done
    fi
fi

# ---- Codec: no_std ---------------------------------------------------------

step "Codec tests without std"
run cargo test -p paho-mqtt-codec --no-default-features --no-fail-fast
run cargo test -p paho-mqtt-codec --no-default-features --features serde --no-fail-fast
run cargo clippy -p paho-mqtt-codec --no-deps --all-targets --no-default-features -- -D warnings

step "Codec build for a bare-metal target (${NOSTD_TARGET})"
if rustup target list --installed | grep -q "^${NOSTD_TARGET}$"; then
    run cargo build -p paho-mqtt-codec --no-default-features --target "${NOSTD_TARGET}"
    run cargo build -p paho-mqtt-codec --no-default-features --features serde --target "${NOSTD_TARGET}"
else
    skip "target not installed (rustup target add ${NOSTD_TARGET})"
fi

# ---- Codec: benchmarks -----------------------------------------------------

step "Codec benchmarks compile"
run cargo bench -p paho-mqtt-codec --no-run
if [[ ${BENCH} == 1 ]]; then
    step "Codec benchmarks run"
    run cargo bench -p paho-mqtt-codec --bench codec
fi

# ---- Codec: fuzz targets ---------------------------------------------------

if [[ ${FUZZ} == 1 ]]; then
    step "Codec fuzz targets (60 s each)"
    if have_toolchain nightly && command -v cargo-fuzz >/dev/null; then
        for TARGET in decode roundtrip; do
            run bash -c "cd paho-mqtt-codec && cargo +nightly fuzz run ${TARGET} -- -max_total_time=60 -max_len=4096"
        done
    else
        skip "needs nightly toolchain and cargo-fuzz (cargo install cargo-fuzz)"
    fi
fi

# ---- Integration tests -----------------------------------------------------

if [[ ${INTEGRATION} == 1 ]]; then
    step "Integration tests against localhost broker"
    # The TLS tests bring their own broker and certificates, so the TLS
    # features cost nothing more than the build; one provider for each
    # backend, and `encrypted-keys` on one, as the encrypted key test checks
    # both with and without it.
    for FEATURES in "tokio,tls,websocket,encrypted-keys,aws-lc" "smol,smol-tls,smol-websocket,ring"; do
        run cargo test --test integration --no-default-features --features "${FEATURES}" --no-fail-fast
    done
fi

printf "\n*** All builds succeeded ***\n"
