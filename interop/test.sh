#!/bin/bash
set -euo pipefail

COUNT=${1:-1000}
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
QUEUE_FILE=$(mktemp /tmp/shaq-interop-XXXXXX)
RUST_PID=""

cleanup() {
    [ -n "$RUST_PID" ] && kill "$RUST_PID" 2>/dev/null || true
    wait 2>/dev/null || true
    rm -f "$QUEUE_FILE"
}
trap cleanup EXIT

echo "=== shaq cross-language interop test ==="
echo "Items: $COUNT"
echo ""

echo "Building Rust writer..."
(cd "$SCRIPT_DIR/rust" && cargo build --release --quiet 2>&1)
RUST_BIN="$SCRIPT_DIR/rust/target/release/shaq-interop"

echo "Building Go reader..."
(cd "$SCRIPT_DIR/go" && go build -o "$SCRIPT_DIR/go/reader" . 2>&1)
GO_BIN="$SCRIPT_DIR/go/reader"

echo ""

run_test() {
    local mode=$1

    "$RUST_BIN" "$mode" "$QUEUE_FILE" "$COUNT" &
    RUST_PID=$!

    sleep 1

    "$GO_BIN" "$mode" "$QUEUE_FILE" "$COUNT"
    local go_exit=$?

    kill "$RUST_PID" 2>/dev/null || true
    wait "$RUST_PID" 2>/dev/null || true
    RUST_PID=""

    return $go_exit
}

echo "--- Test 1: Rust SPSC -> Go SPSC ---"
run_test spsc
echo "PASS"
echo ""

echo "--- Test 2: Rust MPMC -> Go MPMC ---"
run_test mpmc
echo "PASS"
echo ""

echo "=== All interop tests passed ==="
