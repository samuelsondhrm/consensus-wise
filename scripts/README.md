# Project scripts

Run `./scripts/check.sh` for the same formatting, compilation, Clippy, test and
build checks used by CI. The script locates the repository root automatically
and stops at the first failure. It requires the pinned Rust toolchain.

## Operational scripts (PIC4)

Add demo, partition and network-impairment scripts here. Verify the official impairment command before implementation and provide cleanup. Normal restart must preserve node data.
