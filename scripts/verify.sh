#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
: "${CARGO_TARGET_DIR:=$PWD/target}"
: "${RANGECAIRN_TEST_ROOT:=$PWD/var/tests}"
: "${RANGECAIRN_RUN_ROOT:=$PWD/var}"
export CARGO_TARGET_DIR RANGECAIRN_TEST_ROOT

mkdir -p "$RANGECAIRN_TEST_ROOT" "$RANGECAIRN_RUN_ROOT"
cargo test --locked --offline -- --test-threads=1
cargo build --release --locked --offline
python3 scripts/blackbox.py --bin "$CARGO_TARGET_DIR/release/rangecairn" --work "$RANGECAIRN_RUN_ROOT"
python3 scripts/flush_pipeline.py --bin "$CARGO_TARGET_DIR/release/rangecairn" --work "$RANGECAIRN_RUN_ROOT"
