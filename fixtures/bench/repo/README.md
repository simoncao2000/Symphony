# Todo Toy Repo

A minimal POSIX-shell todo CLI used as the Symphony Phase 6H benchmark fixture repository.

## Usage

Set `TODO_FILE` to choose where items are stored (defaults to `.todo.txt` in the current directory):

- `bin/todo add <text>` — appends `[ ] <text>` to `TODO_FILE`.
- `bin/todo list` — prints all items in `TODO_FILE` (empty output if missing).

## Tests

```sh
./test.sh
```
