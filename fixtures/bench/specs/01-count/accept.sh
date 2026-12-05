#!/bin/sh
set -eu

./test.sh >/dev/null

TMP_TODO="$(mktemp)"
trap 'rm -f "$TMP_TODO"' EXIT
rm -f "$TMP_TODO"
export TODO_FILE="$TMP_TODO"

# Missing file -> 0
c0="$(./bin/todo count)"
[ "$c0" = "0" ] || { echo "expected 0 on missing file, got '$c0'" >&2; exit 1; }

# Empty file -> 0
: > "$TODO_FILE"
c_empty="$(./bin/todo count)"
[ "$c_empty" = "0" ] || { echo "expected 0 on empty file, got '$c_empty'" >&2; exit 1; }

# Two items -> 2
./bin/todo add "first"
./bin/todo add "second"
c2="$(./bin/todo count)"
[ "$c2" = "2" ] || { echo "expected 2 after two adds, got '$c2'" >&2; exit 1; }

echo "01-count acceptance passed"
