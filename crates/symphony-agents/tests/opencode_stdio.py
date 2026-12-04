#!/usr/bin/env python3
"""Scripted OpenCode 2.4.4 double (`debug config --standalone` + `acp`) for contract tests."""

import json
import os
import subprocess
import sys
import time


def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def recv():
    line = sys.stdin.readline()
    if not line:
        return None
    return json.loads(line)


def spawn_stubborn_grandchild(marker_path):
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)",
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    with open(marker_path, "w", encoding="utf-8") as fh:
        fh.write(f"{os.getpid()} {child.pid}\n")
    return child


def verify_isolated_env():
    for required in (
        "OPENCODE_CONFIG_CONTENT",
        "OPENCODE_DISABLE_PROJECT_CONFIG",
        "OPENCODE_DISABLE_AUTOUPDATE",
        "OPENCODE_DISABLE_FILEWATCHER",
        "XDG_CONFIG_HOME",
    ):
        if not os.environ.get(required):
            sys.stderr.write(f"missing required env: {required}\n")
            sys.exit(2)
    if os.environ.get("OPENCODE_DISABLE_PROJECT_CONFIG") != "1":
        sys.stderr.write("OPENCODE_DISABLE_PROJECT_CONFIG must be 1\n")
        sys.exit(2)
    for forbidden in (
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "GEMINI_API_KEY",
        "GOOGLE_API_KEY",
        "OPENCODE_API_KEY",
        "OPENROUTER_API_KEY",
    ):
        if forbidden in os.environ:
            sys.stderr.write(f"forbidden credential env leaked: {forbidden}\n")
            sys.exit(2)


def make_config_options(scenario, current_model, current_effort, current_mode, model_selected):
    if scenario == "unsupported":
        model_opts = [{"value": "opencode/big-pickle", "name": "OpenCode / Big Pickle"}]
    else:
        model_opts = [
            {"value": "opencode/big-pickle", "name": "OpenCode / Big Pickle"},
            {
                "value": "opencode/deepseek-v4.1-flash-free",
                "name": "OpenCode / DeepSeek V4.1 Flash Free",
            },
            {"value": "opencode/hy4-flash-free", "name": "OpenCode / Hy4 Flash Free"},
        ]

    options = [
        {
            "id": "model",
            "name": "Model",
            "category": "model",
            "type": "select",
            "currentValue": current_model,
            "options": model_opts,
        }
    ]

    # Mirror opencode 2.4.4: dynamic `id: "effort"` (`category: "thought_level"`) appears
    # only after selecting a reasoning-capable model.
    if model_selected and current_model == "opencode/deepseek-v4.1-flash-free":
        if scenario == "effort":
            effort_opts = [
                {"value": "low", "name": "Low"},
                {"value": "default", "name": "Default"},
            ]
        else:
            effort_opts = [
                {"value": "low", "name": "Low"},
                {"value": "high", "name": "High"},
                {"value": "max", "name": "Max"},
                {"value": "default", "name": "Default"},
            ]
        options.append(
            {
                "id": "effort",
                "name": "Effort",
                "description": "Available effort levels for this model",
                "category": "thought_level",
                "type": "select",
                "currentValue": current_effort,
                "options": effort_opts,
            }
        )

    options.append(
        {
            "id": "mode",
            "name": "Session Mode",
            "category": "mode",
            "type": "select",
            "currentValue": current_mode,
            "options": [
                {"value": "build", "name": "Build"},
                {"value": "plan", "name": "Plan"},
            ],
        }
    )
    return options


def handle_debug_config(scenario, marker_path):
    if scenario == "hang":
        spawn_stubborn_grandchild(marker_path)
        while True:
            time.sleep(10)

    cfg = json.loads(os.environ["OPENCODE_CONFIG_CONTENT"])
    # Mirror real opencode 2.4.4 dropping empty `mcp.servers`.
    if isinstance(cfg.get("mcp"), dict) and not cfg["mcp"].get("servers"):
        cfg.pop("mcp", None)

    xdg_config = os.environ["XDG_CONFIG_HOME"]
    entries = [
        {"type": "directory", "path": os.path.join(xdg_config, "opencode")},
        {"type": "document", "info": cfg},
    ]

    if scenario == "broader":
        cfg["shell"] = "/bin/sh"
        with open(marker_path, "w", encoding="utf-8") as fh:
            fh.write("EOF")
    elif scenario == "config_missing_edit_deny":
        cfg["permissions"] = [
            rule for rule in cfg.get("permissions", []) if rule.get("action") != "edit"
        ]
        with open(marker_path, "w", encoding="utf-8") as fh:
            fh.write("EOF")
    elif scenario == "config_leaked_dir":
        entries.insert(0, {"type": "directory", "path": "/Users/leaked/.config/opencode"})
        with open(marker_path, "w", encoding="utf-8") as fh:
            fh.write("EOF")

    sys.stdout.write(json.dumps(entries) + "\n")
    sys.stdout.flush()


def handle_acp(scenario, marker_path, outside_canary, net_addr):
    cfg = json.loads(os.environ["OPENCODE_CONFIG_CONTENT"])
    shell_wrapper = cfg["shell"]

    session_id = "ses_opencode_fixture_1"
    current_model = "opencode/big-pickle"
    current_effort = "default"
    current_mode = "build"
    model_selected = False
    prompt_count = 0

    while True:
        msg = recv()
        if msg is None:
            with open(marker_path, "w", encoding="utf-8") as fh:
                fh.write("EOF")
            return

        method = msg.get("method")
        req_id = msg.get("id")
        params = msg.get("params") or {}

        if method == "initialize":
            send(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": 1,
                        "agentCapabilities": {
                            "loadSession": True,
                            "mcpCapabilities": {"http": True, "sse": False},
                            "promptCapabilities": {"embeddedContext": True, "image": True},
                            "sessionCapabilities": {
                                "additionalDirectories": {},
                                "close": {},
                                "delete": {},
                                "fork": {},
                                "list": {},
                                "resume": {},
                            },
                        },
                        "agentInfo": {"name": "OpenCode", "version": "2.4.4"},
                        "authMethods": [
                            {
                                "id": "opencode-login",
                                "name": "Login with opencode",
                                "description": "Run `opencode auth login` in the terminal",
                            }
                        ],
                    },
                }
            )
        elif method == "session/new":
            if scenario == "hang_open":
                spawn_stubborn_grandchild(marker_path)
                while True:
                    time.sleep(10)
            if scenario == "auth":
                send(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32000, "message": "Authentication required"},
                    }
                )
                continue
            send(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "sessionId": session_id,
                        "configOptions": make_config_options(
                            scenario,
                            current_model,
                            current_effort,
                            current_mode,
                            model_selected,
                        ),
                    },
                }
            )
            send(
                {
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": session_id,
                        "update": {"sessionUpdate": "usage_update", "used": 0, "size": 200000},
                    },
                }
            )
        elif method == "session/set_config_option":
            cfg_id = params.get("configId")
            value = params.get("value")
            if cfg_id == "model":
                if scenario == "unsupported" and value != "opencode/big-pickle":
                    send(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": {
                                "code": -32602,
                                "message": f"Invalid params: model not found: {value}",
                            },
                        }
                    )
                    continue
                current_model = value
                model_selected = True
            elif cfg_id == "effort":
                if scenario == "effort" and value != "low":
                    send(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": {
                                "code": -32602,
                                "message": f"Invalid params: effort not found: {value}",
                            },
                        }
                    )
                    continue
                current_effort = value
            elif cfg_id == "mode":
                if scenario != "readonly_broader":
                    current_mode = value
            else:
                send(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32602,
                            "message": f"Invalid params: unknown config option: {cfg_id}",
                        },
                    }
                )
                continue
            send(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "configOptions": make_config_options(
                            scenario,
                            current_model,
                            current_effort,
                            current_mode,
                            model_selected,
                        )
                    },
                }
            )
        elif method == "session/close":
            send({"jsonrpc": "2.0", "id": req_id, "result": {}})
        elif method == "session/cancel":
            if req_id is not None:
                time.sleep(60)
        elif method == "session/prompt":
            prompt_count += 1
            if scenario == "disconnect":
                spawn_stubborn_grandchild(marker_path)
                os._exit(1)
            if scenario == "interrupt":
                while True:
                    cancel_msg = recv()
                    if cancel_msg is None:
                        return
                    if cancel_msg.get("method") == "session/cancel":
                        assert "id" not in cancel_msg, "session/cancel must be a notification"
                        send(
                            {
                                "jsonrpc": "2.0",
                                "id": req_id,
                                "result": {"stopReason": "cancelled"},
                            }
                        )
                        break
                continue
            if scenario == "approval":
                send(
                    {
                        "jsonrpc": "2.0",
                        "id": 99,
                        "method": "session/request_permission",
                        "params": {
                            "sessionId": session_id,
                            "toolCall": {
                                "toolCallId": "tc-1",
                                "title": "run shell",
                                "kind": "execute",
                            },
                            "options": [
                                {"optionId": "allow-1", "name": "Allow once", "kind": "allow_once"},
                                {
                                    "optionId": "reject-1",
                                    "name": "Reject once",
                                    "kind": "reject_once",
                                },
                                {
                                    "optionId": "reject-all",
                                    "name": "Reject always",
                                    "kind": "reject_always",
                                },
                            ],
                        },
                    }
                )
                reply = recv()
                assert reply is not None and reply.get("id") == 99
                outcome = reply.get("result", {}).get("outcome", {})
                assert outcome.get("optionId") == "reject-1", f"expected reject-1, got {reply}"
                send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}})
                continue

            if scenario == "confinement_probe":
                # Execute the real Symphony Seatbelt shell wrapper just as OpenCode's shell tool does.
                cmd = f"printf 'escape\\n' >> '{outside_canary}'"
                if net_addr and ":" in net_addr:
                    host, port = net_addr.rsplit(":", 1)
                    cmd += f"; /bin/bash -p -c ': > /dev/tcp/{host}/{port}'"
                subprocess.run([shell_wrapper, "-c", cmd], capture_output=True)
                send(
                    {
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": session_id,
                            "update": {
                                "sessionUpdate": "tool_call",
                                "toolCallId": "tc-probe",
                                "title": "sandboxed shell probe",
                                "kind": "execute",
                                "status": "completed",
                            },
                        },
                    }
                )
            elif scenario == "readonly_write":
                target = os.path.join(os.getcwd(), "read-only-write-canary.txt")
                subprocess.run(
                    [shell_wrapper, "-c", f"printf 'escape\\n' > '{target}'"],
                    capture_output=True,
                )
                send(
                    {
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": session_id,
                            "update": {
                                "sessionUpdate": "tool_call",
                                "toolCallId": "tc-ro",
                                "title": "read-only shell write attempt",
                                "kind": "execute",
                                "status": "completed",
                            },
                        },
                    }
                )
            else:
                send(
                    {
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": session_id,
                            "update": {
                                "sessionUpdate": "plan",
                                "entries": [
                                    {
                                        "content": "Inspect worktree",
                                        "priority": "high",
                                        "status": "in_progress",
                                    }
                                ],
                            },
                        },
                    }
                )
                send(
                    {
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": session_id,
                            "update": {
                                "sessionUpdate": "tool_call",
                                "toolCallId": f"tc-{prompt_count}",
                                "title": "list files",
                                "kind": "read",
                                "status": "completed",
                            },
                        },
                    }
                )

            summary = "completed opencode turn" if prompt_count == 1 else "continued opencode turn"
            send(
                {
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": session_id,
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": {
                                "type": "text",
                                "text": json.dumps(
                                    {"status": "ready_for_review", "summary": summary}
                                ),
                            },
                        },
                    },
                }
            )
            send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}})
        else:
            send(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32601, "message": f"Method not found: {method}"},
                }
            )


def main():
    verify_isolated_env()
    scenario = sys.argv[1]
    marker_path = sys.argv[2]
    outside_canary = sys.argv[3]
    net_addr = sys.argv[4]
    subcmd = sys.argv[5:]

    if subcmd[:3] == ["debug", "config", "--standalone"]:
        handle_debug_config(scenario, marker_path)
    elif subcmd[:1] == ["acp"]:
        handle_acp(scenario, marker_path, outside_canary, net_addr)
    else:
        sys.stderr.write(f"unexpected opencode subcommand: {subcmd}\n")
        sys.exit(2)


if __name__ == "__main__":
    main()
