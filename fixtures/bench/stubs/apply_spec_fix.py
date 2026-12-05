"""Deterministic fixture edits for BENCH_DRY_RUN=1."""
import os
import pathlib
import stat


def _write_todo(cwd: pathlib.Path, content: str) -> None:
    target = cwd / "bin" / "todo"
    target.write_text(content, encoding="utf-8")
    target.chmod(target.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def apply_for_prompt(cwd: pathlib.Path, spec: str, prompt: str) -> str:
    """Apply the minimal edit corresponding to `spec` and `prompt` in `cwd`."""
    todo_path = cwd / "bin" / "todo"
    current = todo_path.read_text(encoding="utf-8")

    if spec == "01-count":
        updated = """#!/bin/sh
set -eu

TODO_FILE="${TODO_FILE:-.todo.txt}"
cmd="${1:-}"
if [ -z "$cmd" ]; then
    echo "usage: todo <add|list|count> [args...]" >&2
    exit 1
fi
shift

case "$cmd" in
    add)
        if [ "$#" -eq 0 ]; then
            echo "todo add requires item text" >&2
            exit 1
        fi
        printf '[ ] %s\\n' "$*" >> "$TODO_FILE"
        ;;
    list)
        if [ -f "$TODO_FILE" ]; then
            cat "$TODO_FILE"
        fi
        ;;
    count)
        if [ ! -f "$TODO_FILE" ]; then
            echo 0
        else
            wc -l < "$TODO_FILE" | tr -d '[:space:]'
            printf '\\n'
        fi
        ;;
    *)
        echo "unknown command: $cmd" >&2
        exit 1
        ;;
esac
"""
        _write_todo(cwd, updated)
        return "implemented todo count subcommand"

    if spec == "02-done":
        updated = """#!/bin/sh
set -eu

TODO_FILE="${TODO_FILE:-.todo.txt}"
cmd="${1:-}"
if [ -z "$cmd" ]; then
    echo "usage: todo <add|list|done> [args...]" >&2
    exit 1
fi
shift

case "$cmd" in
    add)
        if [ "$#" -eq 0 ]; then
            echo "todo add requires item text" >&2
            exit 1
        fi
        printf '[ ] %s\\n' "$*" >> "$TODO_FILE"
        ;;
    list)
        if [ -f "$TODO_FILE" ]; then
            cat "$TODO_FILE"
        fi
        ;;
    done)
        idx="${1:-}"
        case "$idx" in
            ''|*[!0-9]*)
                echo "todo done requires a positive integer index" >&2
                exit 1
                ;;
        esac
        if [ "$idx" -lt 1 ] || [ ! -f "$TODO_FILE" ]; then
            echo "todo item $idx not found" >&2
            exit 1
        fi
        total="$(wc -l < "$TODO_FILE" | tr -d '[:space:]')"
        if [ "$idx" -gt "$total" ]; then
            echo "todo item $idx out of range (1..$total)" >&2
            exit 1
        fi
        tmp="${TODO_FILE}.tmp.$$"
        awk -v n="$idx" 'NR == n { sub(/^\\[ \\] /, "[x] ") } { print }' "$TODO_FILE" > "$tmp"
        mv "$tmp" "$TODO_FILE"
        ;;
    *)
        echo "unknown command: $cmd" >&2
        exit 1
        ;;
esac
"""
        _write_todo(cwd, updated)
        return "implemented todo done subcommand"

    if spec == "03-filter-plan":
        want_open = "--open" in prompt or "open" in current
        want_clear = "clear-done" in prompt or "clear-done" in current
        list_branch = (
            """    list)
        if [ -f "$TODO_FILE" ]; then
            if [ "${1:-}" = "--open" ]; then
                grep '^\\[ \\] ' "$TODO_FILE" || true
            else
                cat "$TODO_FILE"
            fi
        fi
        ;;"""
            if want_open
            else """    list)
        if [ -f "$TODO_FILE" ]; then
            cat "$TODO_FILE"
        fi
        ;;"""
        )
        clear_branch = (
            """    clear-done)
        if [ -f "$TODO_FILE" ]; then
            tmp="${TODO_FILE}.tmp.$$"
            grep -v '^\\[x\\] ' "$TODO_FILE" > "$tmp" || true
            mv "$tmp" "$TODO_FILE"
        fi
        ;;
"""
            if want_clear
            else ""
        )
        updated = f"""#!/bin/sh
set -eu

TODO_FILE="${{TODO_FILE:-.todo.txt}}"
cmd="${{1:-}}"
if [ -z "$cmd" ]; then
    echo "usage: todo <add|list|clear-done> [args...]" >&2
    exit 1
fi
shift

case "$cmd" in
    add)
        if [ "$#" -eq 0 ]; then
            echo "todo add requires item text" >&2
            exit 1
        fi
        printf '[ ] %s\\n' "$*" >> "$TODO_FILE"
        ;;
{list_branch}
{clear_branch}    *)
        echo "unknown command: $cmd" >&2
        exit 1
        ;;
esac
"""
        _write_todo(cwd, updated)
        parts = []
        if want_open:
            parts.append("list --open")
        if want_clear:
            parts.append("clear-done")
        return f"implemented {', '.join(parts) or 'plan step'}"

    raise ValueError(f"unknown benchmark spec: {spec}")
