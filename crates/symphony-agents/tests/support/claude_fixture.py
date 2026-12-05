#!/usr/bin/python3
import json
import os
import signal
import sys
import time
import uuid

scenario, marker = setup
args = sys.argv[1:]
worker_tmp = os.path.realpath(os.environ["CLAUDE_CODE_TMPDIR"])
settings_dir = os.path.realpath(os.path.dirname(args[args.index("--settings") + 1]))
assert os.path.isdir(worker_tmp) and os.path.dirname(worker_tmp) == settings_dir
if "--session-id" in args or "--resume" in args:
    assert os.path.commonpath([os.getcwd(), worker_tmp]) != os.getcwd()
settings = json.load(open(args[args.index("--settings") + 1]))
assert args[args.index("--setting-sources") + 1] == ""
mode = "acceptEdits"
assert args[args.index("--permission-mode") + 1] == mode
assert args[args.index("--permission-prompts") + 1] == "host"
assert "--safe-mode" in args and "--strict-mcp-config" in args
assert not any(key in os.environ for key in ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"))
sandbox = settings["sandbox"]
assert sandbox["enabled"] and sandbox["failIfUnavailable"]
assert not sandbox["allowUnsandboxedCommands"] and not sandbox["excludedCommands"]
permissions = settings["permissions"]
assert "crates.io" in sandbox["network"]["allowedDomains"]
assert {"WebFetch", "WebSearch"} <= set(permissions["allow"])
assert {"Bash(rm *)", "Bash(git push *)", "Bash(sudo *)"} <= set(permissions["ask"])
for tool in ("Read", "Edit"):
    for path in ("~/.ssh/**", "~/.aws/**", "~/.gnupg/**", "~/.config/gh/**",
                 "~/.codex/**", "~/.claude.json", "~/.netrc", "//**/.env*",
                 "~/Library/Keychains/**", "//Library/Keychains/**"):
        assert f"{tool}({path})" in permissions["deny"]
assert "~/.ssh" in sandbox["filesystem"]["denyRead"]
assert sandbox["filesystem"]["allowWrite"] == []

if "--resume" in args:
    SESSION = args[args.index("--resume") + 1]
    with open(marker) as file:
        assert file.read() == SESSION
elif "--session-id" in args:
    SESSION = args[args.index("--session-id") + 1]
    assert uuid.UUID(SESSION).version == 4
else:
    SESSION = None


def send(kind, **fields):
    print(json.dumps(dict(type=kind, **fields)), flush=True)


def block_group(crash=False):
    read_fd, write_fd = os.pipe()
    child = os.fork()
    if child == 0:
        os.close(read_fd)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        os.write(write_fd, b"1")
        os.close(write_fd)
        time.sleep(60)
        os._exit(0)
    os.close(write_fd)
    os.read(read_fd, 1)
    os.close(read_fd)
    with open(marker, "w") as file:
        file.write(f"{os.getpid()}\n{child}\n")
    if crash:
        os._exit(1)
    time.sleep(60)


turns = 0
for line in sys.stdin:
    frame = json.loads(line)
    if frame["type"] == "control_request":
        request_id = frame["request_id"]
        if frame["request"]["subtype"] == "initialize":
            if scenario in ("HangDiscovery", "HangOpen"):
                block_group()
            if scenario == "RateLimited":
                send("rate_limit_event", session_id=SESSION,
                     rate_limit_info={"status": "rejected", "resetsAt": 1800000120})
                continue
            model = "missing" if scenario == "UnsupportedModel" else "sonnet"
            efforts = ["low"] if scenario == "UnsupportedEffort" else ["high"]
            response = {
                "sandbox_enabled": True,
                "current_permission_mode": mode,
                "models": [{"value": model, "supportedEffortLevels": efforts}],
                "account": {} if scenario == "AuthError" else {
                    "apiProvider": "firstParty", "subscriptionType": "pro"
                }
            }
        send("control_response", response={
            "subtype": "success", "request_id": request_id, "response": response
        })
    else:
        assert frame["type"] == "user" and frame["session_id"] == SESSION
        if scenario == "ApprovalRequest":
            operation = {"command": "rm ./disposable"}
            send("control_request", request_id="permission", request={
                "subtype": "can_use_tool", "tool_name": "Bash", "input": operation
            })
            reply = sys.stdin.readline()
            if not reply:
                break
            answer = json.loads(reply)
            assert answer["type"] == "control_response", answer
            assert answer["response"]["subtype"] == "success", answer
            assert answer["response"]["request_id"] == "permission", answer
            decision = answer["response"]["response"]
            assert decision == {"behavior": "allow", "updatedInput": operation} or (
                decision["behavior"] == "deny" and decision["message"]
            ), answer
        if scenario == "CrashDuringTurn":
            block_group(crash=True)
        if scenario == "Interrupt":
            block_group()
        if scenario == "Happy":
            with open(marker, "w") as file:
                file.write(SESSION)
        turns += 1
        send("assistant", session_id=SESSION, message={"content": [
            {"type": "text", "text": "Working"},
            {"type": "tool_use", "name": "Bash"},
        ]})
        if scenario == "Usage":
            send("rate_limit_event", session_id=SESSION, rate_limit_info={"status": "allowed_warning"})
        send("result", subtype="success", is_error=False, session_id=SESSION,
             usage={"input_tokens": 10, "output_tokens": 3},
             modelUsage={"sonnet": {
                 "inputTokens": 10 * turns, "outputTokens": 3 * turns,
                 "cacheCreationInputTokens": 4 * turns, "cacheReadInputTokens": 6 * turns,
             }} if turns != 3 else {},
             structured_output={"status": "ready_for_review", "summary": "Ready"})
