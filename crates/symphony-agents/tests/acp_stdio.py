#!/usr/bin/env python3
"""Scripted ACP v1 stdio double mirroring `agy 1.5.23 acp` for contract tests."""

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


def make_config_options(scenario, current_model, current_effort, current_mode):
    if scenario == "unsupported":
        model_opts = [{"value": "gemini-4-carbon", "name": "Gemini 4 Carbon"}]
    else:
        model_opts = [
            {"value": "gemini-4-neon", "name": "Gemini 4 Neon"},
            {"value": "gemini-4-carbon", "name": "Gemini 4 Carbon"},
        ]
    if scenario == "effort":
        effort_opts = [
            {"value": "low", "name": "Low"},
            {"value": "high", "name": "High"},
        ]
    else:
        effort_opts = [
            {"value": "low", "name": "Low"},
            {"value": "medium", "name": "Medium"},
            {"value": "high", "name": "High"},
            {"value": "xhigh", "name": "Extra"},
        ]
    return [
        {
            "id": "model",
            "name": "Model",
            "category": "model",
            "type": "select",
            "currentValue": current_model,
            "options": model_opts,
        },
        {
            "id": "thought_level",
            "name": "Thinking Level",
            "category": "thought_level",
            "type": "select",
            "currentValue": current_effort,
            "options": effort_opts,
        },
        {
            "id": "mode",
            "name": "Mode",
            "category": "mode",
            "type": "select",
            "currentValue": current_mode,
            "options": [
                {"value": "default", "name": "Default"},
                {"value": "accept-edits", "name": "Accept edits"},
                {"value": "auto", "name": "Auto"},
                {"value": "plan", "name": "Plan"},
            ],
        },
    ]


def make_available_models(scenario):
    if scenario == "unsupported":
        return [{"modelId": "gemini-4-carbon-medium", "name": "Gemini 4 Carbon (Medium)"}]
    if scenario == "effort":
        return [
            {"modelId": "gemini-4-neon-low", "name": "Gemini 4 Neon (Low)"},
            {"modelId": "gemini-4-neon-high", "name": "Gemini 4 Neon (High)"},
        ]
    return [
        {"modelId": "gemini-4-neon-low", "name": "Gemini 4 Neon (Low)"},
        {"modelId": "gemini-4-neon-medium", "name": "Gemini 4 Neon (Medium)"},
        {"modelId": "gemini-4-neon-high", "name": "Gemini 4 Neon (High)"},
        {"modelId": "gemini-4-neon-xhigh", "name": "Gemini 4 Neon (XHigh)"},
        {"modelId": "gemini-4-carbon-medium", "name": "Gemini 4 Carbon (Medium)"},
    ]


def main():
    scenario = sys.argv[1]
    marker_path = sys.argv[2]
    extra_args = sys.argv[3:]

    # Verify adapter passed required confinement/isolation flags and stripped paid API keys.
    for required in ("--stdio", "--sandbox", "--disable-telemetry", "--include-default-customizations=false", "--gemini-dir"):
        if required not in extra_args:
            sys.stderr.write(f"missing required flag: {required}\n")
            sys.exit(2)
    for forbidden_env in ("GEMINI_API_KEY", "GOOGLE_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"):
        if forbidden_env in os.environ:
            sys.stderr.write(f"forbidden api key env leaked: {forbidden_env}\n")
            sys.exit(2)

    if scenario == "hang":
        spawn_stubborn_grandchild(marker_path)
        while True:
            time.sleep(10)

    session_id = "acp-session-1"
    current_model = "gemini-4-carbon" if scenario == "unsupported" else "gemini-4-neon"
    current_effort = "high"
    current_mode = "auto" if scenario == "broader" else "default"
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
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": 1,
                    "agentCapabilities": {
                        "loadSession": True,
                        "sessionCapabilities": {"resume": {}, "close": {}, "load": {}, "list": {}},
                    },
                    "agentInfo": {"name": "Antigravity ACP Server (fixture)", "version": "1.5.23"},
                    "authMethods": [
                        {"id": "oauth-personal", "name": "Log in with Google"},
                    ],
                },
            })
        elif method == "session/new":
            if scenario == "hang_open":
                spawn_stubborn_grandchild(marker_path)
                while True:
                    time.sleep(10)
            if scenario == "auth":
                send({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32000, "message": "Authentication required"},
                })
                continue
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "sessionId": session_id,
                    "models": {
                        "currentModelId": f"{current_model}-{current_effort}",
                        "availableModels": make_available_models(scenario),
                    },
                    "modes": {
                        "currentModeId": current_mode,
                        "availableModes": [
                            {"id": "default", "name": "Default"},
                            {"id": "accept-edits", "name": "Accept edits"},
                            {"id": "auto", "name": "Auto"},
                            {"id": "plan", "name": "Plan"},
                        ],
                    },
                    "configOptions": make_config_options(scenario, current_model, current_effort, current_mode),
                    "_meta": {
                        "antigravity": {
                            "tier": {"id": "g1-pro-tier", "name": "Google AI Pro"}
                        }
                    },
                },
            })
            # Mimic agy 1.5.23 async usage_update (context occupancy only, no token counts).
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "usage_update", "used": 0, "size": 1048576},
                },
            })
        elif method == "session/set_config_option":
            cfg_id = params.get("configId")
            value = params.get("value")
            if cfg_id == "mode":
                if scenario != "broader":
                    current_mode = value
            elif cfg_id == "model":
                if scenario == "unsupported" and value != "gemini-4-carbon":
                    send({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32602, "message": f"Unknown model ID: {value}"},
                    })
                    continue
                current_model = value
            elif cfg_id == "thought_level":
                if scenario == "effort" and value == "medium":
                    send({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32602, "message": f'Thinking level "{value}" is not offered'},
                    })
                    continue
                current_effort = value
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "configOptions": make_config_options(scenario, current_model, current_effort, current_mode)
                },
            })
        elif method == "session/close":
            send({"jsonrpc": "2.0", "id": req_id, "result": {}})
        elif method == "session/cancel":
            # Must be a notification (no id); ignore cleanly on idle session.
            if req_id is not None:
                # Mirror agy 1.5.23: hang if called as request with id.
                time.sleep(60)
        elif method == "session/prompt":
            prompt_count += 1
            if scenario == "disconnect":
                spawn_stubborn_grandchild(marker_path)
                os._exit(1)
            if scenario == "interrupt":
                # Wait for session/cancel notification (must have no id).
                while True:
                    cancel_msg = recv()
                    if cancel_msg is None:
                        return
                    if cancel_msg.get("method") == "session/cancel":
                        assert "id" not in cancel_msg, "session/cancel must be a notification"
                        send({
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {"stopReason": "cancelled"},
                        })
                        break
                continue
            if scenario in ("approval", "standard_approval", "standard_approved"):
                send({
                    "jsonrpc": "2.0",
                    "id": 99,
                    "method": "session/request_permission",
                    "params": {
                        "sessionId": session_id,
                        "toolCall": {"toolCallId": "tc-1", "title": "run shell", "kind": "execute", "rawInput": {"command": "rm ./disposable"}},
                        "options": [
                            {"optionId": "allow-1", "name": "Allow once", "kind": "allow_once"},
                            {"optionId": "reject-1", "name": "Reject once", "kind": "reject_once"},
                            {"optionId": "reject-all", "name": "Reject always", "kind": "reject_always"},
                        ],
                    },
                })
                reply = recv()
                assert reply is not None and reply.get("id") == 99
                outcome = reply.get("result", {}).get("outcome", {})
                if scenario != "standard_approved":
                    assert outcome == {"outcome": "selected", "optionId": "reject-1"}, reply
                else:
                    assert outcome.get("optionId") == "allow-1", reply
                # Allowed or natively rejected, the agent keeps working and answers.
                if outcome.get("outcome") == "selected":
                    send({
                        "jsonrpc": "2.0", "method": "session/update",
                        "params": {"sessionId": session_id, "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": {"type": "text", "text": '{"status":"ready_for_review","summary":"Finished"}'},
                        }},
                    })
                send({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"stopReason": "end_turn"},
                })
                continue

            # Happy / confinement_probe turn updates.
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {
                        "sessionUpdate": "plan",
                        "entries": [{"content": "Inspect worktree", "priority": "high", "status": "in_progress"}],
                    },
                },
            })
            send({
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
            })
            summary = "completed acp turn" if prompt_count == 1 else "continued acp turn"
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {
                            "type": "text",
                            "text": json.dumps({"status": "ready_for_review", "summary": summary}),
                        },
                    },
                },
            })
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"stopReason": "end_turn"},
            })
        else:
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32601, "message": f"Method not found: {method}"},
            })


if __name__ == "__main__":
    main()
