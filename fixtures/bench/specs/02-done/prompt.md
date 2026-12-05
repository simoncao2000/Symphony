Add a `done <N>` subcommand to `bin/todo`.

Requirements:
- `bin/todo done <N>` marks the 1-based item `<N>` in `TODO_FILE` as completed by replacing a leading `[ ] ` on line `<N>` with `[x] `.
- If `<N>` is missing, not a positive integer, `TODO_FILE` does not exist, or `<N>` exceeds the number of lines in `TODO_FILE`, print an error to stderr and exit non-zero without corrupting `TODO_FILE`.
- Preserve existing `add` and `list` behavior and keep `./test.sh` passing.
