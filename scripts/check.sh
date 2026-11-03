#!/bin/sh
set -eu

case "$*" in
    "") ;;
    -h|--help)
        printf '%s\n' 'Usage: scripts/check.sh' 'Run formatting, compilation, Clippy, tests, and build checks.'
        exit 0
        ;;
    *)
        printf '%s\n' 'Usage: scripts/check.sh (no arguments; --help for help)' >&2
        exit 2
        ;;
esac

CDPATH= cd -- "$(dirname -- "$0")/.."

cargo fmt --all -- --check
cargo check --workspace --all-targets --locked
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --locked
cargo build --workspace --locked
