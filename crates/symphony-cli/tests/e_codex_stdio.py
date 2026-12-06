"""Scripted Codex 0.172.0 App Server for Milestone E end-to-end CLI tests."""
import json
import os
import pathlib
import sys
import threading
import time

scenario = sys.argv[1]
control_dir = pathlib.Path(sys.argv[2])
canonical = sys.argv[3]

cwd = os.getcwd()
home = pathlib.Path(os.environ["CODEX_HOME"])
assert home.parent == pathlib.Path(os.environ["HOME"]), (home, os.environ["HOME"])
assert "OPENAI_API_KEY" not in os.environ

control_dir.mkdir(parents=True, exist_ok=True)
expected_id = 0
write_lock = threading.Lock()


def send(frame):
    with write_lock:
        print(json.dumps(frame), flush=True)


def read_msg():
    line = sys.stdin.readline()
    if not line:
        return None
    return json.loads(line)


def read(method):
    global expected_id
    req = read_msg()
    assert req is not None, f"unexpected EOF waiting for {method}"
    assert req["method"] == method, req
    if method == "initialized":
        assert "id" not in req
        return None
    assert req["id"] == expected_id, (req["id"], expected_id, method)
    expected_id += 1
    return req["params"]


def reply(payload, req_id=None):
    rid = (expected_id - 1) if req_id is None else req_id
    send({"id": rid, "result": payload})


def notify(method, payload):
    send({"method": method, "params": payload})



def bump_counter(name):
    path = control_dir / f"{name}.count"
    lock_path = control_dir / f"{name}.lock"
    # Simple atomic-ish increment via exclusive lock file or retry
    while True:
        try:
            fd = os.open(str(lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(fd)
            break
        except FileExistsError:
            time.sleep(0.005)
    try:
        val = int(path.read_text().strip()) if path.exists() else 0
        val += 1
        path.write_text(str(val))
        return val
    finally:
        try:
            lock_path.unlink()
        except FileNotFoundError:
            pass


def append_jsonl(name, obj):
    with open(control_dir / name, "a") as f:
        f.write(json.dumps(obj) + "\n")


def complete_turn(thread_id, turn_id, status, summary, usage_total=100, unknown_usage=False):
    if unknown_usage:
        notify("thread/tokenUsage/updated", {
            "threadId": thread_id,
            "turnId": turn_id,
            "tokenUsage": {"total": {}, "last": {"inputTokens": 0, "outputTokens": 0, "totalTokens": 0, "cachedInputTokens": 0, "reasoningOutputTokens": 0}},
        })
    elif usage_total is not None:
        inp = usage_total // 2
        outp = usage_total - inp
        notify("thread/tokenUsage/updated", {
            "threadId": thread_id,
            "turnId": turn_id,
            "tokenUsage": {
                "total": {"inputTokens": inp, "outputTokens": outp, "totalTokens": usage_total, "cachedInputTokens": 0, "reasoningOutputTokens": 0},
                "last": {"inputTokens": inp, "outputTokens": outp, "totalTokens": usage_total, "cachedInputTokens": 0, "reasoningOutputTokens": 0},
            },
        })
    notify("item/completed", {
        "threadId": thread_id,
        "turnId": turn_id,
        "completedAtMs": 1,
        "item": {
            "type": "agentMessage",
            "id": f"item-{turn_id}",
            "phase": "final_answer",
            "text": json.dumps({"status": status, "summary": summary}),
        },
    })
    notify("turn/completed", {
        "threadId": thread_id,
        "turn": {"id": turn_id, "status": "completed", "items": [], "itemsView": "notLoaded", "error": None},
    })


def handshake():
    read("initialize")
    reply({"codexHome": str(home)})
    read("initialized")

    read("account/read")
    reply({"account": {"type": "chatgpt"}, "requiresOpenaiAuth": True})

    read("model/list")
    reply({
        "data": [{
            "id": "m-1",
            "model": "gpt-6.2-sol",
            "supportedReasoningEfforts": [{"reasoningEffort": "high"}],
        }],
        "nextCursor": None,
    })

    read("account/rateLimits/read")
    if scenario == "rate_limited":
        reset_epoch = int(time.time()) + 30
        reply({
            "rateLimits": {
                "primary": {"usedPercent": 100, "resetsAt": reset_epoch},
                "secondary": None,
            }
        })
    else:
        reply({"rateLimits": {"primary": {"usedPercent": 10, "resetsAt": None}, "secondary": None}})


handshake()

# Wait for either EOF (discovery-only call) or thread/start (session call).
next_req = read_msg()
if next_req is None:
    sys.exit(0)

assert next_req["method"] == "thread/start", next_req
assert next_req["id"] == expected_id
expected_id += 1
session_num = bump_counter("session")
thread_id = f"thr-{session_num}-{os.getpid()}"
params = next_req["params"]
thread_obj = {
    "id": thread_id,
    "cwd": params["cwd"],
    "ephemeral": params["ephemeral"],
    "modelProvider": params["modelProvider"],
}
reply({
    "approvalPolicy": params["approvalPolicy"],
    "cwd": params["cwd"],
    "model": params["model"],
    "modelProvider": params["modelProvider"],
    "reasoningEffort": params["config"]["model_reasoning_effort"],
    "sandbox": (
        {"type": "readOnly", "networkAccess": False}
        if params.get("sandbox") == "read-only"
        else {
            "type": "workspaceWrite",
            "writableRoots": [],
            "networkAccess": True,
            "excludeTmpdirEnvVar": True,
            "excludeSlashTmp": True,
        }
    ),
    "thread": thread_obj,
})
notify("thread/started", {"thread": thread_obj})

turn_idx = 0
while True:
    req = read_msg()
    if req is None:
        sys.exit(0)
    if req["method"] == "turn/start":
        assert req["id"] == expected_id
        expected_id += 1
        turn_idx += 1
        global_turn = bump_counter("turn")
        turn_id = f"turn-{session_num}-{turn_idx}"
        input_text = req["params"]["input"][0]["text"]
        append_jsonl("turns.jsonl", {
            "session": session_num,
            "thread_id": thread_id,
            "turn_idx": turn_idx,
            "global_turn": global_turn,
            "turn_id": turn_id,
            "cwd": cwd,
            "input": input_text,
        })
        reply({"turn": {"id": turn_id, "status": "inProgress", "items": [], "error": None}})

        if scenario == "write_ready":
            target = pathlib.Path(cwd) / f"deliverable-{global_turn}.txt"
            target.write_text(f"completed turn {global_turn}\n")
            complete_turn(thread_id, turn_id, "ready_for_review", f"wrote {target.name}", usage_total=120)

        elif scenario == "approval_then_write":
            # Escalation request first; record Symphony's reply, then finish inside the sandbox.
            send({"id": "esc-1", "method": "item/commandExecution/requestApproval", "params": {
                "threadId": thread_id, "turnId": turn_id, "itemId": "cmd-1",
                "command": "/bin/zsh -c './test.sh && rm -f /tmp/outside'", "cwd": cwd,
            }})
            answer = read_msg()
            assert answer is not None and answer.get("id") == "esc-1", answer
            append_jsonl("approval_replies.jsonl", answer)
            target = pathlib.Path(cwd) / f"deliverable-{global_turn}.txt"
            target.write_text(f"completed turn {global_turn}\n")
            complete_turn(thread_id, turn_id, "ready_for_review", f"wrote {target.name}", usage_total=120)

        elif scenario == "gated_write_ready":
            gate_flag = control_dir / f"gate-{global_turn}.enabled"
            if gate_flag.exists():
                (control_dir / f"in-turn-{global_turn}.marker").write_text(f"{thread_id}\n")
                release_flag = control_dir / f"release-{global_turn}.marker"
                deadline = time.time() + 20.0
                while not release_flag.exists() and time.time() < deadline:
                    time.sleep(0.02)
            target = pathlib.Path(cwd) / f"deliverable-{global_turn}.txt"
            target.write_text(f"completed turn {global_turn}\n")
            complete_turn(thread_id, turn_id, "ready_for_review", f"wrote {target.name}", usage_total=120)

        elif scenario == "verify_fail_then_fix":
            has_feedback = "Controller feedback:" in input_text
            if not has_feedback:
                (pathlib.Path(cwd) / "check_state.txt").write_text("FAIL\n")
                complete_turn(thread_id, turn_id, "ready_for_review", "first attempt (will fail check)", usage_total=80)
            else:
                (control_dir / "received_feedback.txt").write_text(input_text)
                (pathlib.Path(cwd) / "check_state.txt").write_text("PASS\n")
                if "Add final note" in input_text:
                    (pathlib.Path(cwd) / "final_note.txt").write_text("requested changes applied\n")
                complete_turn(thread_id, turn_id, "ready_for_review", "fixed after controller feedback", usage_total=160)

        elif scenario == "always_fail_verify":
            (pathlib.Path(cwd) / "check_state.txt").write_text("FAIL\n")
            complete_turn(thread_id, turn_id, "ready_for_review", "always fails verification", usage_total=50)

        elif scenario == "continue_turns":
            # Turns 1..4 return continue; turn 5 returns ready_for_review!
            (pathlib.Path(cwd) / f"step-{global_turn}.txt").write_text(f"step {global_turn}\n")
            if global_turn < 5:
                complete_turn(thread_id, turn_id, "continue", f"continuing after global turn {global_turn}", usage_total=50 * turn_idx)
            else:
                complete_turn(thread_id, turn_id, "ready_for_review", f"finished on global turn {global_turn}", usage_total=50 * turn_idx)

        elif scenario == "stall":
            # Remain completely silent until interrupted or stdin EOF.
            while True:
                msg = read_msg()
                if msg is None:
                    sys.exit(0)
                if msg["method"] == "turn/interrupt":
                    reply({}, req_id=msg["id"])
                    notify("turn/completed", {
                        "threadId": thread_id,
                        "turn": {"id": turn_id, "status": "interrupted", "items": [], "itemsView": "notLoaded", "error": None},
                    })
                    break

        elif scenario == "flood":
            stop_flood = threading.Event()
            def flood_worker():
                i = 0
                while not stop_flood.is_set() and i < 20000:
                    notify("item/agentMessage/delta", {
                        "threadId": thread_id,
                        "turnId": turn_id,
                        "itemId": "delta-1",
                        "delta": f"flood-chunk-{i} " + ("x" * 64),
                    })
                    i += 1
                    if i % 50 == 0:
                        time.sleep(0.001)
            t = threading.Thread(target=flood_worker, daemon=True)
            t.start()
            while True:
                msg = read_msg()
                if msg is None:
                    stop_flood.set()
                    sys.exit(0)
                if msg["method"] == "turn/interrupt":
                    stop_flood.set()
                    reply({}, req_id=msg["id"])
                    notify("turn/completed", {
                        "threadId": thread_id,
                        "turn": {"id": turn_id, "status": "interrupted", "items": [], "itemsView": "notLoaded", "error": None},
                    })
                    break

        elif scenario == "unknown_usage_and_secret":
            (pathlib.Path(cwd) / "secret_test.txt").write_text("clean content\n")
            complete_turn(
                thread_id,
                turn_id,
                "ready_for_review",
                "summary with OPENAI_API_KEY=sk-proj-synthetic1234567890 Bearer bearer_secret_xyz987 ghp_githubpatsecret12345",
                unknown_usage=True,
            )

        elif scenario == "plan_steps":
            if "You are a planning controller" in input_text:
                plan = {
                    "title": "Parallel feature",
                    "description": "Build the feature in parallel.",
                    "steps": [
                        {"title": "write a", "description": "Create a.txt.", "depends_on": []},
                        {"title": "write b", "description": "Create b.txt.", "depends_on": []},
                        {"title": "verify both", "description": "Check both files, then write verify.txt.", "depends_on": [0, 1]},
                    ],
                }
                complete_turn(thread_id, turn_id, "ready_for_review", json.dumps(plan), usage_total=50)
            else:
                worktree = pathlib.Path(cwd)
                title_line = next((line for line in input_text.splitlines() if line.startswith("Task ")), "")
                if "write a" in title_line:
                    (worktree / "a.txt").write_text("a\n")
                    (control_dir / "started-a.marker").write_text("a\n")
                    deadline = time.time() + 10.0
                    while time.time() < deadline and not (control_dir / "started-b.marker").exists():
                        time.sleep(0.02)
                    if (control_dir / "started-b.marker").exists():
                        (worktree / "overlap-a.txt").write_text("parallel\n")
                    complete_turn(thread_id, turn_id, "ready_for_review", "handoff from write a", usage_total=60)
                elif "write b" in title_line:
                    (worktree / "b.txt").write_text("b\n")
                    (control_dir / "started-b.marker").write_text("b\n")
                    deadline = time.time() + 10.0
                    while time.time() < deadline and not (control_dir / "started-a.marker").exists():
                        time.sleep(0.02)
                    if (control_dir / "started-a.marker").exists():
                        (worktree / "overlap-b.txt").write_text("parallel\n")
                    complete_turn(thread_id, turn_id, "ready_for_review", "handoff from write b", usage_total=60)
                elif "verify both" in title_line:
                    (control_dir / "verify_prompt.txt").write_text(input_text)
                    missing = [name for name in ("a.txt", "b.txt", "overlap-a.txt", "overlap-b.txt") if not (worktree / name).exists()]
                    (control_dir / "verify_result.txt").write_text("ok\n" if not missing else "missing: " + ",".join(missing) + "\n")
                    (worktree / "verify.txt").write_text("verified\n")
                    complete_turn(thread_id, turn_id, "ready_for_review", "verified both handoffs", usage_total=70)
                else:
                    raise AssertionError(f"unexpected plan step: {title_line}")

        elif scenario == "plan_stall":
            if "You are a planning controller" in input_text:
                plan = {
                    "title": "Stalled parallel feature",
                    "description": "",
                    "steps": [
                        {"title": "stall a", "description": "", "depends_on": []},
                        {"title": "stall b", "description": "", "depends_on": []},
                        {"title": "join", "description": "", "depends_on": [0, 1]},
                    ],
                }
                complete_turn(thread_id, turn_id, "ready_for_review", json.dumps(plan), usage_total=50)
            else:
                title_line = next((line for line in input_text.splitlines() if line.startswith("Task ")), "")
                if "join" in title_line:
                    (control_dir / "join_started.marker").write_text("join\n")
                name = "a" if "stall a" in title_line else "b" if "stall b" in title_line else "join"
                (control_dir / f"pid-{name}.txt").write_text(str(os.getpid()))
                while True:
                    msg = read_msg()
                    if msg is None:
                        sys.exit(0)
                    if msg["method"] == "turn/interrupt":
                        reply({}, req_id=msg["id"])
                        notify("turn/completed", {
                            "threadId": thread_id,
                            "turn": {"id": turn_id, "status": "interrupted", "items": [], "itemsView": "notLoaded", "error": None},
                        })
                        break

        elif scenario == "plan_invalid":
            if "You are a planning controller" in input_text:
                complete_turn(thread_id, turn_id, "ready_for_review", "not a plan", usage_total=50)
            else:
                (pathlib.Path(cwd) / f"deliverable-{global_turn}.txt").write_text("fallback\n")
                complete_turn(thread_id, turn_id, "ready_for_review", "single task fallback", usage_total=60)

        elif scenario == "fast_cycle":
            (pathlib.Path(cwd) / "cycle.txt").write_text(f"cycle {global_turn}\n")
            complete_turn(thread_id, turn_id, "ready_for_review", f"cycle {global_turn} done", usage_total=40)

        else:
            raise AssertionError(f"unknown scenario {scenario}")
    elif req["method"] == "turn/interrupt":
        reply({}, req_id=req["id"])
    else:
        raise AssertionError(f"unexpected request {req}")
