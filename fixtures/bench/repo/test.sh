#!/bin/sh
set -eu

TMP_TODO="$(mktemp)"
trap 'rm -f "$TMP_TODO"' EXIT
rm -f "$TMP_TODO"

export TODO_FILE="$TMP_TODO"

# Empty list on missing file
out="$(./bin/todo list)"
[ -z "$out" ]

# Add and list two items
./bin/todo add "Write benchmark spec"
./bin/todo add "Verify token accounting"
expected="$(printf '[ ] Write benchmark spec\n[ ] Verify token accounting')"
actual="$(./bin/todo list)"
[ "$actual" = "$expected" ]

echo "base todo tests passed"
