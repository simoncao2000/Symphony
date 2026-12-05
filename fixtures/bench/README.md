# Symphony Benchmark Harness

Measures total tokens per successfully completed task across three execution arms using the same toy repository (`repo/`), the same model (default `gpt-6.2-sol`), the same prompt text (`specs/<SPEC>/prompt.md`), and the same deterministic acceptance test (`specs/<SPEC>/accept.sh`).

Prerequisites: POSIX `sh`, `git`, and `python3` (harness glue only; Symphony itself needs no Python).

## Toy repo and specs

- `repo/` — minimal POSIX-shell `bin/todo` CLI (`add`, `list`) with base smoke test `test.sh`.
- `specs/01-count` — add `bin/todo count` (single task).
- `specs/02-done` — add `bin/todo done <N>` with validation (single task).
- `specs/03-filter-plan` — 2-section Markdown plan (`## Add --open filter to list` and `## Add clear-done subcommand`); Symphony splits it via `symphony run --plan` into a 2-step stacked chain while `manual` and `t3-delegation` receive the exact same `prompt.md`.

## Dry-run verification (no live providers or paid quota)

Run all specs through both scripted arms using Symphony's scripted Codex App Server fixture and the `codex exec` stub:

```sh
RESULTS=/tmp/bench-dry-run.csv
rm -f "$RESULTS"
for spec in 01-count 02-done 03-filter-plan; do
  BENCH_DRY_RUN=1 BENCH_RESULTS_CSV="$RESULTS" ./fixtures/bench/run.sh symphony "$spec"
  BENCH_DRY_RUN=1 BENCH_RESULTS_CSV="$RESULTS" ./fixtures/bench/run.sh manual "$spec"
done
./fixtures/bench/summarize.sh "$RESULTS"
```

## Live runs (operator-authorized only)

Ensure `symphony` is built (`cargo build --release -p symphony-cli`) and `codex` is logged in:

```sh
./fixtures/bench/run.sh symphony 01-count gpt-6.2-sol
./fixtures/bench/run.sh manual   01-count gpt-6.2-sol
./fixtures/bench/summarize.sh
```

- `symphony` initializes a fresh temp copy with `symphony init`, runs `symphony run` (or `symphony run --plan` for multi-section specs), waits for `HumanReview` or `Done`, reads tokens from `symphony task show --json` (summing `chain_usage` for split plans), and runs `accept.sh` in the task worktree.
- `manual` runs a single `codex exec --json` session in a fresh temp copy, sums token usage from `turn.completed` JSONL events, and runs `accept.sh`.
- Unavailable token counts are always recorded as `unknown`, never `0`.

## CSV schema

Results are appended to `fixtures/bench/results.csv` (override with `BENCH_RESULTS_CSV`):

```csv
arm,spec,model,success,input_tokens,output_tokens,total_tokens,wall_seconds
```

## Third arm: T3 delegation (manual protocol)

T3 delegation cannot be driven from a standalone shell script. Run it manually with the exact same inputs and acceptance check:

1. Prepare a fresh workspace copy:
   ```sh
   WORK="$(mktemp -d)"
   cp -R fixtures/bench/repo/. "$WORK"/
   (cd "$WORK" && git init -q -b main && git add . && git commit -q -m "Seed benchmark fixture repo")
   echo "$WORK"
   ```
2. Start a T3 delegation / child task targeting `$WORK` with model `gpt-6.2-sol` (or your chosen `<MODEL>`) and paste the **verbatim** contents of `fixtures/bench/specs/<SPEC>/prompt.md` as the task prompt. Record start and end wall-clock time (`wall_seconds`).
3. Once the delegation finishes, run the deterministic acceptance test in `$WORK`:
   ```sh
   (cd "$WORK" && /bin/sh /abs/path/to/fixtures/bench/specs/<SPEC>/accept.sh)
   ```
   Record `true` if exit code is `0`, otherwise `false`.
4. Read `input_tokens`, `output_tokens`, and `total_tokens` from T3 / provider usage telemetry. If any count is unavailable, enter `unknown` (never `0`).
5. Append one CSV row to `fixtures/bench/results.csv`:
   ```csv
   t3-delegation,<spec>,<model>,<true|false>,<input_tokens|unknown>,<output_tokens|unknown>,<total_tokens|unknown>,<wall_seconds>
   ```
   Example row:
   ```csv
   t3-delegation,01-count,gpt-6.2-sol,true,1240,380,1620,18.40
   ```
6. Re-run `./fixtures/bench/summarize.sh` to compare `tokens_per_success` across `symphony`, `manual`, and `t3-delegation`.
