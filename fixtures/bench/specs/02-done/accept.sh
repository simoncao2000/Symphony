#!/bin/sh
set -eu

./test.sh >/dev/null

TMP_TODO="$(mktemp)"
trap 'rm -f "$TMP_TODO"' EXIT
rm -f "$TMP_TODO"
export TODO_FILE="$TMP_TODO"

# Missing file should fail
if ./bin/todo done 1 >/dev/null 2>&1; then
    echo "expected done 1 on missing file to fail" >&2
    exit 1
fi

./bin/todo add "first"
./bin/todo add "second"
./bin/todo add "third"

./bin/todo done 2

expected="$(printf '[ ] first\n[x] second\n[ ] third')"
actual="$(./bin/todo list)"
[ "$actual" = "$expected" ] || { echo "unexpected list output: $actual" >&2; exit 1; }

# Invalid indices must fail and leave file unchanged
if ./bin/todo done 0 >/dev/null 2>&1; then
    echo "expected done 0 to fail" >&2
    exit 1
fi
if ./bin/todo done 4 >/dev/null 2>&1; then
    echo "expected done 4 to fail" >&2
    exit 1
fi
if ./bin/todo done abc >/dev/null 2>&1; then
    echo "expected done abc to fail" >&2
    exit 1
fi

after_err="$(./bin/todo list)"
[ "$after_err" = "$expected" ] || { echo "file modified on invalid done" >&2; exit 1; }

echo "02-done acceptance passed"
