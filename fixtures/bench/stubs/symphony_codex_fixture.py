"""Scripted Codex App Server fixture for BENCH_DRY_RUN=1."""
import json
import os
import pathlib
import sys
import threading

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import apply_spec_fix  # noqa: E402

spec = sys.argv[1]
model = sys.argv[2]
cwd = pathlib.Path(os.getcwd())
home = pathlib.Path(os.environ.get("CODEX_HOME", os.environ.get("HOME", "/tmp")))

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
        return None
    assert req["id"] == expected_id, (req["id"], expected_id, method)
    expected_id += 1
    return req["params"]


def reply(payload, req_id=None):
    rid = (expected_id - 1) if req_id is None else req_id
    send({"id": rid, "result": payload})


def notify(method, payload):
    send({"method": method, "params": payload})


# Handshake matching Codex App Server protocol
read("initialize")
reply({"codexHome": str(home)})
read("initialized")

read("account/read")
reply({"account": {"type": "chatgpt"}, "requiresOpenaiAuth": True})

read("model/list")
reply(
    {
        "data": [
            {
                "id": "m-bench",
                "model": model,
                "supportedReasoningEfforts": [
                    {"reasoningEffort": "medium"},
                    {"reasoningEffort": "high"},
                ],
            }
        ],
        "nextCursor": None,
    }
)

read("account/rateLimits/read")
reply({"rateLimits": {"primary": {"usedPercent": 5, "resetsAt": None}, "secondary": None}})

# Either discovery-only EOF or thread/start
next_req = read_msg()
if next_req is None:
    sys.exit(0)

assert next_req["method"] == "thread/start", next_req
assert next_req["id"] == expected_id
expected_id += 1

params = next_req["params"]
thread_id = f"bench-thr-{os.getpid()}"
thread_obj = {
    "id": thread_id,
    "cwd": params["cwd"],
    "ephemeral": params["ephemeral"],
    "modelProvider": params["modelProvider"],
}
reply(
    {
        "approvalPolicy": params["approvalPolicy"],
        "cwd": params["cwd"],
        "model": params["model"],
        "modelProvider": params["modelProvider"],
        "reasoningEffort": params["config"]["model_reasoning_effort"],
        "sandbox": {
            "type": "workspaceWrite",
            "writableRoots": [],
            "networkAccess": True,
            "excludeTmpdirEnvVar": True,
            "excludeSlashTmp": True,
        },
        "thread": thread_obj,
    }
)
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
        turn_id = f"bench-turn-{os.getpid()}-{turn_idx}"
        input_text = req["params"]["input"][0]["text"]
        reply({"turn": {"id": turn_id, "status": "inProgress", "items": [], "error": None}})

        summary = apply_spec_fix.apply_for_prompt(cwd, spec, input_text)

        # Deterministic synthetic token counts proportional to prompt size (dry-run only)
        input_tokens = 320 + len(input_text)
        output_tokens = 180
        total_tokens = input_tokens + output_tokens
        usage_obj = {
            "inputTokens": input_tokens,
            "outputTokens": output_tokens,
            "totalTokens": total_tokens,
            "cachedInputTokens": 0,
            "reasoningOutputTokens": 0,
        }
        notify(
            "thread/tokenUsage/updated",
            {
                "threadId": thread_id,
                "turnId": turn_id,
                "tokenUsage": {"total": usage_obj, "last": usage_obj},
            },
        )
        notify(
            "item/completed",
            {
                "threadId": thread_id,
                "turnId": turn_id,
                "completedAtMs": 1,
                "item": {
                    "type": "agentMessage",
                    "id": f"item-{turn_id}",
                    "phase": "final_answer",
                    "text": json.dumps({"status": "ready_for_review", "summary": summary}),
                },
            },
        )
        notify(
            "turn/completed",
            {
                "threadId": thread_id,
                "turn": {
                    "id": turn_id,
                    "status": "completed",
                    "items": [],
                    "itemsView": "notLoaded",
                    "error": None,
                },
            },
        )
    elif req["method"] == "turn/interrupt":
        reply({}, req_id=req["id"])
        sys.exit(0)
