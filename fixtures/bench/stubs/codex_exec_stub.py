"""Stub for `codex exec --json` used when BENCH_DRY_RUN=1."""
import json
import os
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import apply_spec_fix  # noqa: E402


def main() -> int:
    spec = os.environ["BENCH_SPEC"]
    model = os.environ.get("BENCH_MODEL", "gpt-6.2-sol")
    cwd = pathlib.Path(os.getcwd())

    # Consume --cd if passed on CLI
    args = sys.argv[1:]
    i = 0
    while i < len(args):
        if args[i] in ("--cd", "-C") and i + 1 < len(args):
            cwd = pathlib.Path(args[i + 1])
            i += 2
        else:
            i += 1

    prompt = sys.stdin.read()
    summary = apply_spec_fix.apply_for_prompt(cwd, spec, prompt)

    input_tokens = 450 + len(prompt)
    output_tokens = 240
    total_tokens = input_tokens + output_tokens

    print(json.dumps({"type": "thread.started", "thread_id": "stub-manual-1", "model": model}), flush=True)
    print(json.dumps({"type": "turn.started"}), flush=True)
    print(
        json.dumps(
            {
                "type": "item.completed",
                "item": {"id": "item-1", "type": "agent_message", "text": summary},
            }
        ),
        flush=True,
    )
    print(
        json.dumps(
            {
                "type": "turn.completed",
                "usage": {
                    "input_tokens": input_tokens,
                    "output_tokens": output_tokens,
                    "total_tokens": total_tokens,
                },
            }
        ),
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
