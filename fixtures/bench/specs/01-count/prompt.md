Add a `count` subcommand to `bin/todo`.

Requirements:
- `bin/todo count` prints the integer number of lines in `TODO_FILE` (with no leading whitespace).
- If `TODO_FILE` does not exist or is empty, `bin/todo count` prints `0` and exits 0.
- Preserve existing `add` and `list` behavior and keep `./test.sh` passing.
