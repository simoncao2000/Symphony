# Add open-item filtering and clear-done to `bin/todo`

Keep existing `add` and `list` behavior intact and keep `./test.sh` passing at every step.

## Add --open filter to list

Update `bin/todo list` so `bin/todo list --open` prints only incomplete items (lines starting with `[ ] `). Plain `bin/todo list` continues printing all lines.

## Add clear-done subcommand

Add `bin/todo clear-done` to remove completed items (lines starting with `[x] `) from `TODO_FILE`, keeping incomplete items intact. If `TODO_FILE` does not exist, succeed with no error.
