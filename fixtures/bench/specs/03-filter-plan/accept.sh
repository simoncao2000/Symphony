#!/bin/sh
set -eu

./test.sh >/dev/null

TMP_TODO="$(mktemp)"
trap 'rm -f "$TMP_TODO"' EXIT
rm -f "$TMP_TODO"
export TODO_FILE="$TMP_TODO"

# clear-done on missing file succeeds
./bin/todo clear-done

printf '[ ] open one\n[x] done one\n[ ] open two\n[x] done two\n' > "$TODO_FILE"

open_out="$(./bin/todo list --open)"
expected_open="$(printf '[ ] open one\n[ ] open two')"
[ "$open_out" = "$expected_open" ] || { echo "unexpected list --open output: $open_out" >&2; exit 1; }

all_out="$(./bin/todo list)"
expected_all="$(printf '[ ] open one\n[x] done one\n[ ] open two\n[x] done two')"
[ "$all_out" = "$expected_all" ] || { echo "plain list changed unexpectedly: $all_out" >&2; exit 1; }

./bin/todo clear-done
after_clear="$(./bin/todo list)"
[ "$after_clear" = "$expected_open" ] || { echo "unexpected list after clear-done: $after_clear" >&2; exit 1; }

echo "03-filter-plan acceptance passed"
