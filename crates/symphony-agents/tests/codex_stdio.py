"""Scripted App Server. Each invocation checks its input and records EOF."""
import json
import os
import pathlib
import subprocess
import sys
import time

scenario, marker, canonical, trace = sys.argv[1:]
cwd = os.getcwd()
home = pathlib.Path(os.environ["CODEX_HOME"])
assert home.parent == pathlib.Path(os.environ["HOME"])
assert "OPENAI_API_KEY" not in os.environ
expected_id = 0
approval_schemas = {
    "command": "CommandExecutionRequestApproval",
    "file": "FileChangeRequestApproval",
    "permission": "PermissionsRequestApproval",
    "input": "ToolRequestUserInput",
}


def record(schema, payload):
    if trace:
        with open(trace, "a") as output:
            output.write(json.dumps([schema, payload]) + "\n")


def read(method, schema=None):
    global expected_id
    request = json.loads(sys.stdin.readline())
    assert request["method"] == method, request
    if method == "initialized":
        assert "id" not in request
        record("ClientNotification", request)
        return None
    assert request["id"] == expected_id, request
    expected_id += 1
    record("ClientRequest", request)
    return request["params"]


def send(frame):
    print(json.dumps(frame), flush=True)


def reply(payload, schema=None):
    if schema:
        record(schema, payload)
    send({"id": expected_id - 1, "result": payload})


def fail(code, message, data=None):
    send({"id": expected_id - 1, "error": {"code": code, "message": message, "data": data}})


def notify(method, payload, schema=None):
    if schema:
        record(schema, payload)
    send({"method": method, "params": payload})


def finish():
    assert sys.stdin.read() == ""
    pathlib.Path(marker).write_text("EOF")
    sys.exit(0)


def spawn_grandchild_and_record_pids():
    grandchild = subprocess.Popen(
        [
            canonical,
            "-c",
            "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)",
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    tmp = f"{marker}.tmp"
    pathlib.Path(tmp).write_text(f"{os.getpid()}\n{grandchild.pid}\n")
    os.replace(tmp, marker)
    return grandchild


def turn(id_, status, error=None):
    return {"id": id_, "status": status, "items": [], "itemsView": "notLoaded", "error": error}


def item(id_, phase, text, thread_id=None):
    fields = {"type": "agentMessage", "id": id_, "text": text}
    if phase != "omit":
        fields["phase"] = phase
    notify("item/completed", {
        "threadId": thread_id or thread["id"], "turnId": turn_id,
        "completedAtMs": 1, "item": fields,
    }, "v2/ItemCompletedNotification")


def complete(status, error=None):
    notify("turn/completed", {"threadId": thread["id"], "turn": turn(turn_id, status, error)},
           "v2/TurnCompletedNotification")


def tokens(total):
    return {"inputTokens": total // 2, "outputTokens": total - total // 2, "totalTokens": total,
            "cachedInputTokens": 0, "reasoningOutputTokens": 0}


def usage(total):
    counts = tokens(total) if total is not None else {}
    notify("thread/tokenUsage/updated", {"threadId": thread["id"], "turnId": turn_id,
           "tokenUsage": {"total": counts, "last": tokens(1)}},
           "v2/ThreadTokenUsageUpdatedNotification" if total is not None else None)


approval = "on-request"
config = (home / "config.toml").read_text()
assert 'approval_policy = "on-request"' in config
assert 'inherit = "none"' in config
assert 'pattern=["git", "push"], decision="prompt"' in (home / "rules" / "symphony.rules").read_text()

assert read("initialize")["clientInfo"]["name"] == "symphony"
if scenario == "hang":
    spawn_grandchild_and_record_pids()
    time.sleep(30)
if scenario == "oversize":
    print("x" * (256 * 1024 + 1), flush=True)
    finish()
if scenario == "malformed":
    print("{broken", flush=True)
    finish()
if scenario == "crash":
    sys.exit(17)
if scenario == "eof":
    sys.exit(0)
if scenario == "wrong_id":
    send({"id": 999, "result": {}})
    finish()

init = {"codexHome": str(home), "platformFamily": "unix", "platformOs": "macos", "userAgent": "fixture"}
if scenario == "chunked":
    raw = json.dumps({"id": 0, "result": init})
    sys.stdout.write(raw[:10])
    sys.stdout.flush()
    time.sleep(0.03)
    print(raw[10:], flush=True)
else:
    reply(init, "v1/InitializeResponse")
read("initialized")
notify("remoteControl/status/changed", {"status": "disabled"})
assert read("account/read") == {"refreshToken": False}
account = ({"type": "apiKey"} if scenario == "auth" else
           {"type": "chatgpt", "email": "fixture@example.invalid", "planType": "plus"})
reply({"account": account, "requiresOpenaiAuth": True}, "v2/GetAccountResponse")
assert read("model/list")["cursor"] is None
reply({"data": [], "nextCursor": "more"}, "v2/ModelListResponse")
assert read("model/list")["cursor"] == "more"
model = "other" if scenario == "unsupported" else "gpt-6.2-sol"
effort = "medium" if scenario == "effort" else "high"
model_entry = {
    "id": model, "model": model, "supportedReasoningEfforts": [{"reasoningEffort": effort, "description": ""}],
    "defaultReasoningEffort": effort, "displayName": model, "description": "", "hidden": False,
    "inputModalities": ["text"], "isDefault": True, "supportsPersonality": False,
    "defaultServiceTier": None, "additionalSpeedTiers": [], "serviceTiers": [],
    "upgrade": None, "upgradeInfo": None,
}
reply({"data": [model_entry]}, "v2/ModelListResponse")
if scenario in {"auth", "unsupported", "effort"}:
    if pathlib.Path(cwd) == home.parent.parent / "work":
        assert ".symphony-tmp" not in config
        assert 'GIT_CONFIG_COUNT = "2"' in config
        assert not (pathlib.Path(cwd) / ".symphony-tmp").exists()
    else:
        wt_tmp = pathlib.Path(cwd) / ".symphony-tmp"
        assert wt_tmp.is_dir() and not wt_tmp.is_symlink(), wt_tmp
        assert 'GIT_CONFIG_COUNT = "3"' in config
        assert f"TMPDIR = {json.dumps(str(wt_tmp))}" in config
    finish()
assert read("account/rateLimits/read") is None
limit = {"primary": {"usedPercent": 100, "resetsAt": 4102444800}} if scenario == "rate" else {}
reply({"rateLimits": limit}, "v2/GetAccountRateLimitsResponse")
if scenario in {"discover", "chunked", "rate"}:
    assert ".symphony-tmp" not in config
    assert 'GIT_CONFIG_COUNT = "2"' in config
    assert not (pathlib.Path(cwd) / ".symphony-tmp").exists()
    finish()

request = read("thread/start")
expected_thread_start = {
    "cwd": cwd,
    "ephemeral": True,
    "approvalPolicy": approval,
    "approvalsReviewer": "user",
    "model": model,
    "modelProvider": "openai",
    "config": {"model_reasoning_effort": effort},
}
if scenario in {"read_only_write", "read_only_broader"}:
    expected_thread_start["sandbox"] = "read-only"
    assert ".symphony-tmp" not in config
    assert 'GIT_CONFIG_COUNT = "2"' in config
    assert not (pathlib.Path(cwd) / ".symphony-tmp").exists()
else:
    expected_thread_start["sandbox"] = "workspace-write"
    expected_thread_start["config"]["sandbox_workspace_write"] = {
        "network_access": True, "exclude_tmpdir_env_var": True, "exclude_slash_tmp": True,
    }
    wt_tmp = pathlib.Path(cwd) / ".symphony-tmp"
    assert wt_tmp.is_dir() and not wt_tmp.is_symlink(), wt_tmp
    assert 'GIT_CONFIG_COUNT = "3"' in config
    assert 'GIT_CONFIG_KEY_2 = "core.excludesFile"' in config
    assert f"TMPDIR = {json.dumps(str(wt_tmp))}" in config
    assert f"TEMP = {json.dumps(str(wt_tmp))}" in config
    assert f"TMP = {json.dumps(str(wt_tmp))}" in config
assert request == expected_thread_start, request
if scenario == "hang_open":
    spawn_grandchild_and_record_pids()
    time.sleep(30)
if scenario == "sandbox":
    fail(-32603, "sandbox-exec: execvp() failed: Operation not permitted")
    finish()
thread_id = "thread-b" if scenario == "usage_new" else "thread-a"
thread = {"id": thread_id, "sessionId": thread_id, "cwd": cwd, "ephemeral": True,
          "cliVersion": "0.172.0", "createdAt": 1, "updatedAt": 1, "preview": "", "projectId": None,
          "modelProvider": "openai", "source": "cli", "status": {"type": "idle"}, "turns": []}
sandbox_reply = (
    {"type": "readOnly", "networkAccess": False}
    if scenario == "read_only_write"
    else {"type": "workspaceWrite", "writableRoots": [], "networkAccess": scenario != "standard_wrong_network",
          "excludeTmpdirEnvVar": True, "excludeSlashTmp": True}
)
thread_reply = {"thread": thread, "cwd": cwd, "approvalPolicy": approval, "approvalsReviewer": "user",
                "model": model, "modelProvider": "openai", "reasoningEffort": effort,
                "sandbox": sandbox_reply}
if scenario == "happy":
    notify("thread/started", {"thread": thread}, "v2/ThreadStartedNotification")
reply(thread_reply, "v2/ThreadStartResponse")
if scenario == "read_only_broader":
    finish()
if scenario != "happy":
    notify("thread/started", {"thread": thread}, "v2/ThreadStartedNotification")

for index in range(2 if scenario == "happy" else 1):
    request = read("turn/start")
    if scenario != "read_only_write":
        assert request["sandboxPolicy"] == {
            "type": "workspaceWrite", "writableRoots": [cwd], "networkAccess": True,
            "excludeTmpdirEnvVar": True, "excludeSlashTmp": True,
        }
    turn_id = f"turn-{index + 1}"
    assert request["threadId"] == thread_id and request["effort"] == effort and request["model"] == model
    assert request["input"][0]["text"] == ("initial prompt" if index == 0 else "Continue."), request
    assert request["outputSchema"]["required"] == ["status", "summary"]
    if scenario == "read_only_write":
        notify(
            "item/started",
            {
                "threadId": thread_id,
                "turnId": turn_id,
                "startedAtMs": 1,
                "item": {"type": "commandExecution", "id": "probe", "text": scenario},
            },
            "v2/ItemStartedNotification",
        )
    if scenario == "happy" and index == 0:
        notify("item/agentMessage/delta", {"threadId": thread_id, "turnId": turn_id, "itemId": "msg", "delta": "partial"},
               "v2/AgentMessageDeltaNotification")
    reply({"turn": turn(turn_id, "inProgress")}, "v2/TurnStartResponse")

    if scenario == "approved_command":
        send({"id": "command", "method": "item/commandExecution/requestApproval", "params": {
            "threadId": thread_id, "turnId": turn_id, "itemId": "command",
            "command": "echo approved", "cwd": cwd,
        }})
        response = json.loads(sys.stdin.readline())
        assert response == {"id": "command", "result": {"decision": "accept"}}, response

    if scenario in {"approval", "input"}:
        notify("item/agentMessage/delta", {"threadId": thread_id, "turnId": turn_id, "itemId": "msg",
               "delta": "before approval"}, "v2/AgentMessageDeltaNotification")
        notify("item/started", {"threadId": thread_id, "turnId": turn_id, "startedAtMs": 1,
               "item": {"type": "plan", "id": "plan", "text": "work"}}, "v2/ItemStartedNotification")
        for request_id, method, expected in [
            ("command", "item/commandExecution/requestApproval", {"decision": "decline"}),
            ("file", "item/fileChange/requestApproval", {"decision": "decline"}),
            ("permission", "item/permissions/requestApproval", {"permissions": {}, "scope": "turn"}),
            ("input", "item/tool/requestUserInput", {"answers": {}}),
        ]:
            if (scenario == "input") != (request_id == "input"):
                continue
            params = {"threadId": thread_id, "turnId": turn_id, "itemId": request_id}
            if request_id == "input":
                params.update(questions=[], isBlocking=True)
            else:
                params.update(startedAtMs=1)
            if request_id == "permission":
                params.update(cwd=cwd, permissions={})
            record(approval_schemas[request_id] + "Params", params)
            send({"id": request_id, "method": method, "params": params})
            line = sys.stdin.readline()
            if not line:
                finish()
            response = json.loads(line)
            assert response == {"id": request_id, "result": expected}, response
            record(approval_schemas[request_id] + "Response", response["result"])

    if scenario in {"interrupt", "interrupt_reply_first"}:
        request = read("turn/interrupt")
        assert request == {"threadId": thread_id, "turnId": turn_id}
        if scenario == "interrupt":
            complete("interrupted")
            reply({}, "v2/TurnInterruptResponse")
        else:
            reply({}, "v2/TurnInterruptResponse")
            item("final", "final_answer", '{"status":"ready_for_review","summary":"Ready"}')
            complete("interrupted")
        finish()
    if scenario == "disconnect":
        spawn_grandchild_and_record_pids()
        os._exit(9)
    if scenario == "delayed":
        time.sleep(0.12)
    if scenario.startswith("usage"):
        for count in {"usage": [100, 100, 90, 140], "usage_replay": [140], "usage_new": [10, None]}[scenario]:
            usage(count)
    if scenario == "read_only_write":
        notify(
            "item/started",
            {
                "threadId": thread_id,
                "turnId": turn_id,
                "startedAtMs": 1,
                "item": {"type": "commandExecution", "id": "probe", "text": scenario},
            },
            "v2/ItemStartedNotification",
        )
    if scenario == "happy" and index == 0:
        notify("item/started", {"threadId": thread_id, "turnId": turn_id, "startedAtMs": 1,
               "item": {"type": "plan", "id": "plan", "text": "work"}}, "v2/ItemStartedNotification")
        complete("inProgress")
    final = json.dumps({"status": "ready_for_review", "summary": "Ready"})
    item("stray", "final_answer", final, "unrelated")
    for phase in ("commentary", "omit", None):
        item("intermediate", phase, final)
    if scenario != "missing":
        item("final", "final_answer", "not JSON" if scenario == "bad_final" else final)
    if scenario == "ambiguous":
        item("extra", "final_answer", final)
    if scenario == "failed":
        complete("failed", {"message": "stream disconnected", "codexErrorInfo":
                 {"responseStreamDisconnected": {"httpStatusCode": None}}})
    else:
        complete("completed")
finish()
