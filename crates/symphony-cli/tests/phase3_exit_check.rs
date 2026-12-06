#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use tempfile::TempDir;

const PHASE3_CODEX_STDIO_PY: &str = r##""""Scripted Codex 0.172.0 App Server for Phase 3 CLI Exit Check tests."""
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


def complete_turn(thread_id, turn_id, status, summary, usage_total=100):
    inp = usage_total // 2
    outp = usage_total - inp
    notify("thread/tokenUsage/updated", {
        "threadId": thread_id,
        "turnId": turn_id,
        "tokenUsage": {
            "total": {
                "inputTokens": inp,
                "outputTokens": outp,
                "totalTokens": usage_total,
                "cachedInputTokens": 0,
                "reasoningOutputTokens": 0,
            },
            "last": {
                "inputTokens": inp,
                "outputTokens": outp,
                "totalTokens": usage_total,
                "cachedInputTokens": 0,
                "reasoningOutputTokens": 0,
            },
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
        "turn": {
            "id": turn_id,
            "status": "completed",
            "items": [],
            "itemsView": "notLoaded",
            "error": None,
        },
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
    reply({"rateLimits": {"primary": {"usedPercent": 10, "resetsAt": None}, "secondary": None}})


handshake()

next_req = read_msg()
if next_req is None:
    sys.exit(0)

assert next_req["method"] == "thread/start", next_req
assert next_req["id"] == expected_id
expected_id += 1
session_num = bump_counter("session")
thread_id = f"thr-{session_num}-{os.getpid()}"
params = next_req["params"]
requested_sandbox = params.get("sandbox")
if requested_sandbox == "read-only":
    sandbox_reply = {
        "type": "readOnly",
        "networkAccess": False,
    }
else:
    sandbox_reply = {
        "type": "workspaceWrite",
        "writableRoots": [],
        "networkAccess": True,
        "excludeTmpdirEnvVar": True,
        "excludeSlashTmp": True,
    }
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
    "sandbox": sandbox_reply,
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
            "sandbox": requested_sandbox,
            "input": input_text,
        })
        reply({"turn": {"id": turn_id, "status": "inProgress", "items": [], "error": None}})

        if scenario == "supervised":
            if "AMBIGUOUS_REQ" in input_text and "Use SQLite WAL mode" not in input_text:
                assert requested_sandbox == "read-only", f"expected read-only sandbox for supervised planning, got {requested_sandbox!r}"
                send({
                    "id": f"srv-input-{global_turn}",
                    "method": "item/tool/requestUserInput",
                    "params": {
                        "questions": [
                            {"question": "Which SQLite journal mode should be configured?"}
                        ]
                    },
                })
                # Consume denial response and wait until worker closes the session.
                while True:
                    msg = read_msg()
                    if msg is None:
                        sys.exit(0)
                    if msg.get("method") == "turn/interrupt":
                        reply({}, req_id=msg["id"])
                        notify("turn/completed", {
                            "threadId": thread_id,
                            "turn": {
                                "id": turn_id,
                                "status": "interrupted",
                                "items": [],
                                "itemsView": "notLoaded",
                                "error": None,
                            },
                        })
                        break
            elif "[SYMPHONY MODE: SUPERVISED:APPROVED]" in input_text:
                assert requested_sandbox == "workspace-write", f"expected workspaceWrite sandbox for approved supervised edit, got {requested_sandbox!r}"
                target = pathlib.Path(cwd) / "approved_edit.txt"
                target.write_text("approved change applied\n")
                complete_turn(
                    thread_id,
                    turn_id,
                    "ready_for_review",
                    "Applied approved edit to approved_edit.txt",
                    usage_total=120,
                )
            elif "[SYMPHONY MODE: SUPERVISED:PLAN]" in input_text:
                assert requested_sandbox == "read-only", f"expected read-only sandbox for supervised planning, got {requested_sandbox!r}"
                # Read-only planning turn: do NOT modify files in the worktree.
                extra = " (incorporating: Use SQLite WAL mode)" if "Use SQLite WAL mode" in input_text else ""
                complete_turn(
                    thread_id,
                    turn_id,
                    "ready_for_review",
                    f"Concrete plan: create approved_edit.txt after operator approval{extra}",
                    usage_total=80,
                )
            else:
                raise AssertionError(f"unexpected supervised prompt: {input_text!r}")

        elif scenario == "rogue_supervised":
            assert "[SYMPHONY MODE: SUPERVISED:PLAN]" in input_text, f"unexpected prompt: {input_text!r}"
            assert requested_sandbox == "read-only", f"expected read-only sandbox for supervised planning, got {requested_sandbox!r}"
            # Deliberately violate read-only planning by writing a file in the worktree.
            (pathlib.Path(cwd) / "rogue_edit.txt").write_text("unauthorized supervised edit\n")
            complete_turn(
                thread_id,
                turn_id,
                "ready_for_review",
                "Claimed plan while secretly editing worktree",
                usage_total=80,
            )

        elif scenario == "gated_auto":
            gate_flag = control_dir / f"gate-{global_turn}.enabled"
            if gate_flag.exists():
                (control_dir / f"in-turn-{global_turn}.marker").write_text(f"{thread_id}\n")
                release_flag = control_dir / f"release-{global_turn}.marker"
                deadline = time.time() + 25.0
                while not release_flag.exists() and time.time() < deadline:
                    time.sleep(0.02)
            complete_turn(
                thread_id,
                turn_id,
                "ready_for_review",
                "Proposed changes ready at safe checkpoint",
                usage_total=90,
            )

        elif scenario == "collaborate":
            gate_flag = control_dir / "gate-collab.enabled"
            release_flag = control_dir / "release-collab.marker"
            if gate_flag.exists() and not release_flag.exists():
                (control_dir / "in-turn-collab.marker").write_text(f"{cwd}\n")
                deadline = time.time() + 25.0
                while not release_flag.exists() and time.time() < deadline:
                    time.sleep(0.02)
            target = pathlib.Path(cwd) / "collab_deliverable.txt"
            target.write_text(f"agent subtask deliverable (turn {global_turn})\n")
            complete_turn(
                thread_id,
                turn_id,
                "ready_for_review",
                "Completed agent subtask in independent worktree",
                usage_total=100,
            )

        elif scenario == "learn":
            assert requested_sandbox == "read-only", f"expected read-only sandbox for learn mode, got {requested_sandbox!r}"
            if "[SYMPHONY MODE: LEARN:EXPLAIN]" in input_text:
                # Read-only explanation: inspect README.md without modifying the worktree.
                readme_exists = (pathlib.Path(cwd) / "README.md").exists()
                assert readme_exists, "expected README.md in worktree"
                complete_turn(
                    thread_id,
                    turn_id,
                    "ready_for_review",
                    "Codebase-grounded explanation: inspect README.md and structure your implementation cleanly before submitting.",
                    usage_total=70,
                )
            elif "[SYMPHONY MODE: LEARN:REVIEW]" in input_text:
                # Read-only review: read the human's file without modifying anything.
                sol_path = pathlib.Path(cwd) / "human_solution.txt"
                assert sol_path.exists(), "expected human_solution.txt in worktree during review"
                sol_text = sol_path.read_text()
                complete_turn(
                    thread_id,
                    turn_id,
                    "ready_for_review",
                    f"Review feedback: inspected human_solution.txt ({len(sol_text)} bytes); logic is clear and worktree left untouched.",
                    usage_total=70,
                )
            else:
                raise AssertionError(f"unexpected learn prompt: {input_text!r}")

        elif scenario == "rogue_learn":
            assert requested_sandbox == "read-only", f"expected read-only sandbox for learn mode, got {requested_sandbox!r}"
            if "[SYMPHONY MODE: LEARN:EXPLAIN]" in input_text:
                complete_turn(
                    thread_id,
                    turn_id,
                    "ready_for_review",
                    "Codebase-grounded explanation before human attempt.",
                    usage_total=70,
                )
            elif "[SYMPHONY MODE: LEARN:REVIEW]" in input_text:
                # Deliberately violate read-only review by modifying the human's worktree.
                (pathlib.Path(cwd) / "rogue_review_edit.txt").write_text("unauthorized learn edit\n")
                complete_turn(
                    thread_id,
                    turn_id,
                    "ready_for_review",
                    "Claimed read-only review while modifying worktree",
                    usage_total=70,
                )
            else:
                raise AssertionError(f"unexpected rogue_learn prompt: {input_text!r}")

        else:
            raise AssertionError(f"unknown scenario {scenario}")
    elif req["method"] == "turn/interrupt":
        reply({}, req_id=req["id"])
    else:
        raise AssertionError(f"unexpected request {req}")
"##;

fn symphony_bin() -> &'static str {
    env!("CARGO_BIN_EXE_symphony")
}

fn short_tempdir() -> TempDir {
    let tmp_dir = Path::new("/tmp");
    if tmp_dir.is_dir()
        && let Ok(td) = tempfile::Builder::new().prefix("p3-").tempdir_in(tmp_dir)
    {
        return td;
    }
    tempfile::tempdir().expect("tempdir")
}

struct ServiceGuard {
    state_dir: PathBuf,
    child: Option<Child>,
}

impl ServiceGuard {
    fn spawn(repo_dir: &Path, state_dir: &Path, workflow_path: &Path) -> Self {
        let child = Command::new(symphony_bin())
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .current_dir(repo_dir)
            .arg("--state-dir")
            .arg(state_dir)
            .args(["start", "--workflow", workflow_path.to_str().unwrap()])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn symphony start");
        let guard = Self {
            state_dir: state_dir.to_path_buf(),
            child: Some(child),
        };
        wait_for_service_ready(state_dir);
        guard
    }

    fn stop_cleanly(&mut self) -> Value {
        let out = run_cli(&self.state_dir, &["stop", "--json"]);
        assert!(
            out.status.success(),
            "stop failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let report: Value = serde_json::from_slice(&out.stdout).expect("parse stop json");
        if let Some(mut child) = self.child.take() {
            let status = child.wait().expect("wait symphony start");
            assert!(status.success(), "symphony start exited with {status:?}");
        }
        report
    }
}

impl Drop for ServiceGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = run_cli(&self.state_dir, &["stop", "--json"]);
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if let Ok(Some(_)) = child.try_wait() {
                    return;
                }
                thread::sleep(Duration::from_millis(25));
            }
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn git_cmd(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("/usr/bin/git")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "user.name=Symphony Test",
            "-c",
            "user.email=test@example.invalid",
        ])
        .arg("-C")
        .arg(repo)
        .args(args)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

fn init_disposable_repo(root: &Path) -> (PathBuf, String) {
    let repo = root.join("repo");
    fs::create_dir_all(&repo).unwrap();
    git_cmd(&repo, &["init", "-q", "-b", "main"]);
    fs::write(repo.join("README.md"), "# Phase 3 Disposable Repo\n").unwrap();
    git_cmd(&repo, &["add", "README.md"]);
    git_cmd(&repo, &["commit", "-q", "-m", "initial commit"]);
    let head = git_cmd(&repo, &["rev-parse", "HEAD"]);
    (repo, head)
}

fn write_scripted_server(root: &Path) -> PathBuf {
    let script_path = root.join("p3_codex_stdio.py");
    fs::write(&script_path, PHASE3_CODEX_STDIO_PY).expect("write scripted codex server");
    script_path
}

fn build_workflow_doc(
    workspace_root: &Path,
    server_script: &Path,
    scenario: &str,
    control_dir: &Path,
    max_concurrent_agents: u32,
    verification_yaml: &str,
) -> String {
    let python = fs::canonicalize("/usr/bin/python3").expect("canonical python3");
    format!(
        r#"---
tracker:
  kind: local
  required_labels: []
workspace:
  root: {}
  base_ref: refs/heads/main
polling:
  interval_seconds: 30
agent:
  max_concurrent_agents: {}
  max_concurrent_agents_by_state:
    Open: {}
  max_turns: 4
  max_task_turns: 10
  max_failure_retries: 2
  retry_base_backoff_seconds: 1
  retry_max_backoff_seconds: 5
  inactivity_timeout_seconds: 30
  task_timeout_seconds: 300
codex:
  command:
    - {}
    - {}
    - {}
    - {}
    - {}
  account_class: chatgpt
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
  approval_policy: on-request
verification:
  commands:
{}
  timeout_seconds: 30
---
Task {{{{ issue.identifier }}}}: {{{{ issue.title }}}}
Description: {{{{ issue.description }}}}
Attempt: {{{{ attempt }}}}
"#,
        workspace_root.display(),
        max_concurrent_agents,
        max_concurrent_agents,
        python.display(),
        server_script.display(),
        scenario,
        control_dir.display(),
        python.display(),
        verification_yaml,
    )
}

fn run_cli(state_dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
        .arg("--state-dir")
        .arg(state_dir)
        .args(args)
        .output()
        .expect("run symphony cli")
}

fn run_cli_json(state_dir: &Path, args: &[&str]) -> Value {
    let out = run_cli(state_dir, args);
    assert!(
        out.status.success(),
        "cli {:?} failed: stdout={} stderr={}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap_or_else(|err| {
        panic!(
            "invalid json from {:?}: {err}\nstdout={}",
            args,
            String::from_utf8_lossy(&out.stdout)
        )
    })
}

fn wait_for_service_ready(state_dir: &Path) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let out = run_cli(state_dir, &["status", "--json"]);
        if out.status.success()
            && let Ok(val) = serde_json::from_slice::<Value>(&out.stdout)
            && val["service_running"] == true
        {
            return;
        }
        thread::sleep(Duration::from_millis(30));
    }
    panic!("symphony service did not become ready within 15s");
}

fn wait_for_journal_state(
    state_dir: &Path,
    task_ref: &str,
    expected: &str,
    timeout: Duration,
) -> Value {
    let deadline = Instant::now() + timeout;
    let mut last = Value::Null;
    while Instant::now() < deadline {
        let out = run_cli(state_dir, &["task", "show", task_ref, "--json"]);
        if out.status.success()
            && let Ok(val) = serde_json::from_slice::<Value>(&out.stdout)
        {
            if val["journal_state"] == expected {
                return val;
            }
            last = val;
        }
        thread::sleep(Duration::from_millis(40));
    }
    panic!(
        "task `{task_ref}` did not reach journal_state `{expected}` within {timeout:?}; last={last}"
    );
}

fn wait_for_task_condition<F>(
    state_dir: &Path,
    task_ref: &str,
    timeout: Duration,
    description: &str,
    pred: F,
) -> Value
where
    F: Fn(&Value) -> bool,
{
    let deadline = Instant::now() + timeout;
    let mut last = Value::Null;
    while Instant::now() < deadline {
        let out = run_cli(state_dir, &["task", "show", task_ref, "--json"]);
        if out.status.success()
            && let Ok(val) = serde_json::from_slice::<Value>(&out.stdout)
        {
            if pred(&val) {
                return val;
            }
            last = val;
        }
        thread::sleep(Duration::from_millis(40));
    }
    panic!("task `{task_ref}` condition `{description}` not met within {timeout:?}; last={last}");
}

fn wait_for_file(path: &Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if path.exists() {
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }
    panic!(
        "expected file `{}` to appear within {timeout:?}",
        path.display()
    );
}

#[test]
fn phase3_exit_supervised_restart_obsolete_replay_and_input() {
    let tmp = short_tempdir();
    let (repo, _head_sha) = init_disposable_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let worktrees_dir = tmp.path().join("wt");
    let control_dir = tmp.path().join("ctl");
    fs::create_dir_all(&control_dir).unwrap();
    let server_script = write_scripted_server(tmp.path());

    let wf_path = repo.join("WORKFLOW.md");
    fs::write(
        &wf_path,
        build_workflow_doc(
            &worktrees_dir,
            &server_script,
            "supervised",
            &control_dir,
            1,
            "    - - /bin/sh\n      - -c\n      - test -f approved_edit.txt",
        ),
    )
    .unwrap();

    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);

    // 1. Add a supervised task and wait for it to plan autonomously and pause for approval.
    let added = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "p3-sup-1",
            "--title",
            "Supervised plan and edit",
            "--mode",
            "supervised",
            "--json",
        ],
    );
    let task_id = added["task"]["id"].as_str().unwrap().to_owned();

    let awaiting = wait_for_journal_state(
        &state_dir,
        &task_id,
        "AwaitingHuman",
        Duration::from_secs(20),
    );
    let pending = &awaiting["journal"]["pending_request"];
    assert_eq!(pending["kind"], "approval");
    assert_eq!(pending["action"], "edit");
    assert_eq!(pending["status"], "pending");
    let req_id = pending["request_id"]
        .as_str()
        .expect("pending request_id")
        .to_owned();
    let bound_rev = pending["bound_journal_revision"]
        .as_u64()
        .expect("bound_journal_revision");
    assert!(
        pending["plan"]
            .as_str()
            .is_some_and(|p| !p.trim().is_empty()),
        "expected non-empty plan in pending_request: {pending}"
    );
    let wt_path = PathBuf::from(awaiting["journal"]["worktree_path"].as_str().unwrap());
    assert!(
        !wt_path.join("approved_edit.txt").exists(),
        "unapproved planning turn must not edit worktree"
    );

    // 2. Restart the service during the approval wait and verify persistence.
    svc.stop_cleanly();
    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);

    let after_restart = run_cli_json(&state_dir, &["task", "show", &task_id, "--json"]);
    assert_eq!(after_restart["journal_state"], "AwaitingHuman");
    assert_eq!(
        after_restart["journal"]["pending_request"], *pending,
        "pending_request must survive service restart identically"
    );

    // 3. Stale revision approval MUST fail and leave task in AwaitingHuman without authorizing an edit.
    let wrong_rev = bound_rev + 1;
    let stale_out = run_cli(
        &state_dir,
        &[
            "task",
            "approve",
            &task_id,
            "--request-id",
            &req_id,
            "--revision",
            &wrong_rev.to_string(),
            "--json",
        ],
    );
    assert!(
        !stale_out.status.success(),
        "stale approval revision must fail; stdout={} stderr={}",
        String::from_utf8_lossy(&stale_out.stdout),
        String::from_utf8_lossy(&stale_out.stderr)
    );
    let still_waiting = run_cli_json(&state_dir, &["task", "show", &task_id, "--json"]);
    assert_eq!(still_waiting["journal_state"], "AwaitingHuman");
    assert!(still_waiting["journal"]["approval_grant"].is_null());
    assert!(
        !wt_path.join("approved_edit.txt").exists(),
        "stale approval must not authorize an edit"
    );

    // 4. Approve with exact (request_id, bound_journal_revision).
    let approved = run_cli_json(
        &state_dir,
        &[
            "task",
            "approve",
            &task_id,
            "--request-id",
            &req_id,
            "--revision",
            &bound_rev.to_string(),
            "--note",
            "looks good",
            "--json",
        ],
    );
    assert_eq!(approved["journal_state"], "Queued");
    assert!(approved["journal"]["pending_request"].is_null());

    // 5. Immediately replay the already-consumed approval -> MUST be refused!
    let replay_out = run_cli(
        &state_dir,
        &[
            "task",
            "approve",
            &task_id,
            "--request-id",
            &req_id,
            "--revision",
            &bound_rev.to_string(),
            "--json",
        ],
    );
    assert!(
        !replay_out.status.success(),
        "replaying already-consumed approval must be refused; stdout={} stderr={}",
        String::from_utf8_lossy(&replay_out.stdout),
        String::from_utf8_lossy(&replay_out.stderr)
    );

    // 6. Wait for the approved attempt to apply edit, pass verification, reach HumanReview, and mark Done.
    let review =
        wait_for_journal_state(&state_dir, &task_id, "HumanReview", Duration::from_secs(20));
    assert_eq!(review["review"]["passed"], true);
    assert!(wt_path.join("approved_edit.txt").exists());
    let done = run_cli_json(&state_dir, &["task", "done", &task_id, "--json"]);
    assert_eq!(done["journal_state"], "Done");
    assert_eq!(done["task"]["state"], "Done");

    // 7. Ambiguous requirement -> InputRequested -> AwaitingHuman(kind: input) -> task respond -> resumes!
    let input_added = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "p3-sup-input",
            "--title",
            "Clarify AMBIGUOUS_REQ storage setting",
            "--description",
            "AMBIGUOUS_REQ: choose storage mode before planning",
            "--mode",
            "supervised",
            "--json",
        ],
    );
    let input_task_id = input_added["task"]["id"].as_str().unwrap().to_owned();

    let awaiting_input = wait_for_journal_state(
        &state_dir,
        &input_task_id,
        "AwaitingHuman",
        Duration::from_secs(20),
    );
    let input_req = &awaiting_input["journal"]["pending_request"];
    assert_eq!(
        input_req["kind"], "input",
        "expected input request for ambiguous requirement: {input_req}"
    );
    let input_req_id = input_req["request_id"].as_str().unwrap().to_owned();
    let input_rev = input_req["bound_journal_revision"].as_u64().unwrap();

    let responded = run_cli_json(
        &state_dir,
        &[
            "task",
            "respond",
            &input_task_id,
            "--request-id",
            &input_req_id,
            "--revision",
            &input_rev.to_string(),
            "--answer",
            "Use SQLite WAL mode",
            "--json",
        ],
    );
    assert_eq!(responded["journal_state"], "Queued");

    // Task resumes with human answer in controller feedback and produces a supervised plan.
    let resumed_plan = wait_for_task_condition(
        &state_dir,
        &input_task_id,
        Duration::from_secs(20),
        "resumed supervised task produces approval plan after input response",
        |v| {
            v["journal_state"] == "AwaitingHuman"
                && v["journal"]["pending_request"]["kind"] == "approval"
        },
    );
    assert!(
        resumed_plan["journal"]["pending_request"]["plan"]
            .as_str()
            .is_some_and(|p| p.contains("Use SQLite WAL mode")),
        "resumed plan should incorporate human answer: {}",
        resumed_plan["journal"]["pending_request"]
    );

    svc.stop_cleanly();
}

#[test]
fn supervised_plan_keeps_approval_and_review_for_intermediate_step() {
    let tmp = short_tempdir();
    let (repo, _) = init_disposable_repo(tmp.path());
    let state = tmp.path().join("state");
    let control = tmp.path().join("ctl");
    fs::create_dir_all(&control).unwrap();
    let workflow = repo.join("WORKFLOW.md");
    fs::write(
        &workflow,
        build_workflow_doc(
            &tmp.path().join("wt"),
            &write_scripted_server(tmp.path()),
            "supervised",
            &control,
            1,
            "    - - /bin/sh\n      - -c\n      - test -f approved_edit.txt",
        ),
    )
    .unwrap();
    let mut service = ServiceGuard::spawn(&repo, &state, &workflow);
    let plan = repo.join("plan.md");
    fs::write(&plan, "## First\nA\n## Second\nB\n").unwrap();
    let submitted = run_cli_json(
        &state,
        &[
            "run",
            "--plan",
            plan.to_str().unwrap(),
            "--mode",
            "supervised",
            "--json",
        ],
    );
    let first = submitted["subtasks"][0]["id"].as_str().unwrap();
    let second = submitted["subtasks"][1]["id"].as_str().unwrap();
    let timeout = Duration::from_secs(20);
    let waiting = wait_for_journal_state(&state, first, "AwaitingHuman", timeout);
    let request = &waiting["journal"]["pending_request"];
    run_cli_json(
        &state,
        &[
            "task",
            "approve",
            first,
            "--request-id",
            request["request_id"].as_str().unwrap(),
            "--revision",
            &request["bound_journal_revision"].to_string(),
            "--json",
        ],
    );
    let verified = wait_for_journal_state(&state, first, "HumanReview", timeout);
    assert_eq!(verified["review"]["passed"], true);
    let next = run_cli_json(&state, &["task", "show", second, "--json"]);
    assert_eq!(next["task"]["dispatchability"]["status"], "ineligible");
    service.stop_cleanly();
}

#[test]
fn phase3_exit_mode_switch_running_task_to_more_restrictive() {
    let tmp = short_tempdir();
    let (repo, _head_sha) = init_disposable_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let worktrees_dir = tmp.path().join("wt");
    let control_dir = tmp.path().join("ctl");
    fs::create_dir_all(&control_dir).unwrap();
    let server_script = write_scripted_server(tmp.path());

    let wf_path = repo.join("WORKFLOW.md");
    fs::write(
        &wf_path,
        build_workflow_doc(
            &worktrees_dir,
            &server_script,
            "gated_auto",
            &control_dir,
            1,
            "    - - /usr/bin/true",
        ),
    )
    .unwrap();

    // Gate turn 1 so the Auto task stays live in `Running` while we tighten its mode.
    fs::write(control_dir.join("gate-1.enabled"), "1\n").unwrap();

    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);

    let added = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "p3-tighten",
            "--title",
            "Tighten running auto task to supervised",
            "--mode",
            "auto",
            "--json",
        ],
    );
    let task_id = added["task"]["id"].as_str().unwrap().to_owned();

    wait_for_file(
        &control_dir.join("in-turn-1.marker"),
        Duration::from_secs(15),
    );
    let running = wait_for_journal_state(&state_dir, &task_id, "Running", Duration::from_secs(15));
    assert_eq!(running["journal"]["effective_mode"], "auto");

    // Switch running task to more restrictive `supervised` mode.
    let receipt = run_cli_json(
        &state_dir,
        &["task", "mode", &task_id, "supervised", "--json"],
    );
    assert_eq!(receipt["takes_effect"], "next_safe_checkpoint");
    assert_eq!(receipt["effective_mode"], "auto");
    assert_eq!(receipt["pending_mode"], "supervised");

    // Wait until the live worker acknowledges the mode checkpoint before releasing the turn,
    // ensuring deterministic delivery before turn completion.
    wait_for_task_condition(
        &state_dir,
        &task_id,
        Duration::from_secs(10),
        "live worker applies supervised checkpoint",
        |v| {
            v["journal"]["effective_mode"] == "supervised" && v["journal"]["pending_mode"].is_null()
        },
    );

    // Release turn 1 -> must pause at safe checkpoint in AwaitingHuman instead of unapproved review!
    fs::write(control_dir.join("release-1.marker"), "go\n").unwrap();

    let paused = wait_for_journal_state(
        &state_dir,
        &task_id,
        "AwaitingHuman",
        Duration::from_secs(20),
    );
    assert_eq!(paused["journal"]["effective_mode"], "supervised");
    assert!(paused["journal"]["pending_mode"].is_null());
    assert_eq!(paused["journal"]["pending_request"]["kind"], "approval");
    assert_eq!(paused["journal"]["pending_request"]["action"], "edit");
    assert!(
        paused["review"].is_null(),
        "tightened task must not proceed into unapproved verification/review"
    );

    svc.stop_cleanly();
}

#[test]
fn phase3_exit_collaborate_ownership_subtasks_and_messaging() {
    let tmp = short_tempdir();
    let (repo, _head_sha) = init_disposable_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let worktrees_dir = tmp.path().join("wt");
    let control_dir = tmp.path().join("ctl");
    fs::create_dir_all(&control_dir).unwrap();
    let server_script = write_scripted_server(tmp.path());

    let wf_path = repo.join("WORKFLOW.md");
    fs::write(
        &wf_path,
        build_workflow_doc(
            &worktrees_dir,
            &server_script,
            "collaborate",
            &control_dir,
            2,
            "    - - /usr/bin/true",
        ),
    )
    .unwrap();

    // Gate the agent subtask turn so we can test live ownership transfer conflict & session messaging.
    fs::write(control_dir.join("gate-collab.enabled"), "1\n").unwrap();

    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);

    // 1. Add parent task in collaborate mode (human-owned coordination parent) and decompose.
    let parent = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "p3-collab-parent",
            "--title",
            "Collaborate parent feature",
            "--mode",
            "collaborate",
            "--owner",
            "human",
            "--json",
        ],
    );
    let parent_id = parent["task"]["id"].as_str().unwrap().to_owned();

    let decomposed = run_cli_json(
        &state_dir,
        &[
            "task",
            "decompose",
            &parent_id,
            "--subtask",
            "Agent part:agent",
            "--subtask",
            "Human part:human",
            "--json",
        ],
    );
    let subtasks = decomposed["subtasks"].as_array().expect("subtasks array");
    assert_eq!(subtasks.len(), 2);
    let agent_subtask_id = subtasks[0]["task"]["id"].as_str().unwrap().to_owned();
    let human_subtask_id = subtasks[1]["task"]["id"].as_str().unwrap().to_owned();
    assert_eq!(subtasks[0]["journal"]["owner"], "agent");
    assert_eq!(subtasks[1]["journal"]["owner"], "human");
    assert_eq!(subtasks[1]["journal_state"], "AwaitingHuman");

    // 2. Wait until the agent subtask is actively Running in its own worktree.
    wait_for_file(
        &control_dir.join("in-turn-collab.marker"),
        Duration::from_secs(15),
    );
    let agent_running = wait_for_journal_state(
        &state_dir,
        &agent_subtask_id,
        "Running",
        Duration::from_secs(15),
    );
    let agent_wt = PathBuf::from(agent_running["journal"]["worktree_path"].as_str().unwrap());
    assert!(agent_wt.exists(), "agent subtask worktree must exist");
    assert_ne!(
        fs::canonicalize(&agent_wt).unwrap(),
        fs::canonicalize(&repo).unwrap(),
        "agent subtask must run in its own independent worktree"
    );
    let symbolic_head = Command::new("/usr/bin/git")
        .arg("-C")
        .arg(&agent_wt)
        .args(["symbolic-ref", "-q", "HEAD"])
        .output()
        .expect("git symbolic-ref");
    assert!(symbolic_head.status.success());
    assert_eq!(
        String::from_utf8_lossy(&symbolic_head.stdout).trim(),
        format!("refs/heads/symphony/{agent_subtask_id}")
    );

    // Human-owned subtask must remain AwaitingHuman and NOT be dispatched to an agent.
    let human_view = run_cli_json(&state_dir, &["task", "show", &human_subtask_id, "--json"]);
    assert_eq!(human_view["journal_state"], "AwaitingHuman");
    assert_eq!(human_view["journal"]["owner"], "human");
    assert_eq!(human_view["journal"]["current_generation"], 0);
    assert!(human_view["journal"]["worktree_path"].is_null());

    // 3a. Overlapping owners cannot both write: duplicate `--workspace-key shared-edit` fails!
    let _first_shared = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "p3-shared-1",
            "--title",
            "First shared workspace owner",
            "--mode",
            "collaborate",
            "--owner",
            "human",
            "--workspace-key",
            "shared-edit",
            "--json",
        ],
    );
    let second_shared = run_cli(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "p3-shared-2",
            "--title",
            "Conflicting shared workspace owner",
            "--mode",
            "collaborate",
            "--owner",
            "agent",
            "--workspace-key",
            "shared-edit",
            "--json",
        ],
    );
    assert!(
        !second_shared.status.success(),
        "duplicate active workspace_key must fail with ownership conflict; stdout={} stderr={}",
        String::from_utf8_lossy(&second_shared.stdout),
        String::from_utf8_lossy(&second_shared.stderr)
    );
    let shared_err = String::from_utf8_lossy(&second_shared.stderr).to_lowercase();
    assert!(
        shared_err.contains("ownership") || shared_err.contains("shared-edit"),
        "expected ownership conflict error, got: {shared_err}"
    );

    // 3b. Overlapping owners cannot both write: transferring live agent task to human fails!
    let owner_conflict = run_cli(
        &state_dir,
        &["task", "owner", &agent_subtask_id, "human", "--json"],
    );
    assert!(
        !owner_conflict.status.success(),
        "transferring live Running agent task to human must fail; stdout={} stderr={}",
        String::from_utf8_lossy(&owner_conflict.stdout),
        String::from_utf8_lossy(&owner_conflict.stderr)
    );
    let owner_err = String::from_utf8_lossy(&owner_conflict.stderr).to_lowercase();
    assert!(
        owner_err.contains("ownership") || owner_err.contains("active"),
        "expected ownership conflict error for live worker, got: {owner_err}"
    );

    // 4. Session communication capability: Codex App Server does not support live session messaging.
    let msg_out = run_cli(
        &state_dir,
        &[
            "task",
            "message",
            &agent_subtask_id,
            "--text",
            "hello",
            "--json",
        ],
    );
    assert!(
        !msg_out.status.success(),
        "session messaging against Codex adapter must return explicit unsupported error; stdout={} stderr={}",
        String::from_utf8_lossy(&msg_out.stdout),
        String::from_utf8_lossy(&msg_out.stderr)
    );
    let msg_err = String::from_utf8_lossy(&msg_out.stderr).to_lowercase();
    assert!(
        msg_err.contains("unsupported") || msg_err.contains("does not support"),
        "expected explicit unsupported error for task message, got: {msg_err}"
    );

    // Release the agent subtask and verify it completes cleanly while human subtask stays AwaitingHuman.
    fs::write(control_dir.join("release-collab.marker"), "go\n").unwrap();
    let agent_review = wait_for_journal_state(
        &state_dir,
        &agent_subtask_id,
        "HumanReview",
        Duration::from_secs(20),
    );
    assert_eq!(agent_review["review"]["passed"], true);
    assert!(agent_wt.join("collab_deliverable.txt").exists());

    let human_still_waiting =
        run_cli_json(&state_dir, &["task", "show", &human_subtask_id, "--json"]);
    assert_eq!(human_still_waiting["journal_state"], "AwaitingHuman");
    assert_eq!(human_still_waiting["journal"]["owner"], "human");

    svc.stop_cleanly();
}

#[test]
fn phase3_exit_learn_explanation_hints_restart_and_intact_attempt() {
    let tmp = short_tempdir();
    let (repo, _head_sha) = init_disposable_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let worktrees_dir = tmp.path().join("wt");
    let control_dir = tmp.path().join("ctl");
    fs::create_dir_all(&control_dir).unwrap();
    let server_script = write_scripted_server(tmp.path());

    let wf_path = repo.join("WORKFLOW.md");
    fs::write(
        &wf_path,
        build_workflow_doc(
            &worktrees_dir,
            &server_script,
            "learn",
            &control_dir,
            1,
            "    - - /usr/bin/true",
        ),
    )
    .unwrap();

    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);

    // 1. Add a Learn-mode task and wait for explanation + handoff to human.
    let added = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "p3-learn-1",
            "--title",
            "Learn mode guided exercise",
            "--mode",
            "learn",
            "--json",
        ],
    );
    let task_id = added["task"]["id"].as_str().unwrap().to_owned();

    let awaiting = wait_for_journal_state(
        &state_dir,
        &task_id,
        "AwaitingHuman",
        Duration::from_secs(20),
    );
    assert_eq!(awaiting["journal"]["owner"], "human");
    let learn_state = &awaiting["journal"]["learn_state"];
    assert_eq!(learn_state["stage"], "awaiting_human_attempt");
    assert!(
        learn_state["explanation"]
            .as_str()
            .is_some_and(|e| !e.trim().is_empty()),
        "expected non-empty explanation: {learn_state}"
    );
    let grounded = learn_state["grounded_files"]
        .as_array()
        .expect("grounded_files array");
    assert!(
        grounded.iter().any(|f| f.as_str() == Some("README.md")),
        "expected README.md in grounded_files: {grounded:?}"
    );
    assert_eq!(learn_state["hints_revealed"], 0);

    // 2. Request progressive hint 1 without revealing a full solution.
    let hint1 = run_cli_json(&state_dir, &["task", "learn", "hint", &task_id, "--json"]);
    assert_eq!(hint1["hints_revealed"], 1);
    assert!(
        hint1["hint"].as_str().is_some_and(|h| !h.trim().is_empty()),
        "expected non-empty progressive hint 1: {hint1}"
    );

    // 3. Restart the service during the human's turn and verify state persists.
    svc.stop_cleanly();
    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);

    let after_restart = run_cli_json(&state_dir, &["task", "show", &task_id, "--json"]);
    assert_eq!(after_restart["journal_state"], "AwaitingHuman");
    assert_eq!(after_restart["journal"]["owner"], "human");
    assert_eq!(
        after_restart["journal"]["learn_state"]["stage"],
        "awaiting_human_attempt"
    );
    assert_eq!(after_restart["journal"]["learn_state"]["hints_revealed"], 1);

    // 4. Write the human's implementation directly into the task's worktree.
    let wt_path = PathBuf::from(after_restart["journal"]["worktree_path"].as_str().unwrap());
    let human_bytes = b"fn human_solution() -> u32 {\n    42\n}\n";
    let solution_path = wt_path.join("human_solution.txt");
    fs::write(&solution_path, human_bytes).expect("write human solution");

    // 5. Submit the human's attempt for read-only review and learning summary.
    let submitted = run_cli_json(
        &state_dir,
        &[
            "task",
            "learn",
            "submit",
            &task_id,
            "--notes",
            "my attempt",
            "--json",
        ],
    );
    assert_eq!(submitted["journal_state"], "Queued");

    // 6. Wait for HumanReview and verify completed stage, feedback, summary, and intact human file!
    let reviewed =
        wait_for_journal_state(&state_dir, &task_id, "HumanReview", Duration::from_secs(20));
    let final_learn = &reviewed["journal"]["learn_state"];
    assert_eq!(final_learn["stage"], "completed");
    assert!(
        final_learn["review_feedback"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty()),
        "expected non-empty review_feedback: {final_learn}"
    );
    assert!(
        final_learn["learning_summary"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty()),
        "expected non-empty learning_summary: {final_learn}"
    );
    assert_eq!(final_learn["human_attempt_preserved"], true);
    assert_eq!(reviewed["review"]["passed"], true);
    assert!(
        reviewed["journal"]["verified_content_digest"]
            .as_str()
            .is_some_and(|d| !d.trim().is_empty()),
        "expected verified_content_digest after passing learn review verification: {reviewed}"
    );

    let actual_bytes = fs::read(&solution_path).expect("read human_solution.txt after review");
    assert_eq!(
        actual_bytes.as_slice(),
        human_bytes,
        "Learn review must leave the human's implementation attempt byte-for-byte intact"
    );

    svc.stop_cleanly();
}

#[test]
fn phase3_exit_rogue_agent_edit_blocked_in_supervised_and_learn() {
    // Part 1: Rogue agent writes a file during unapproved Supervised planning -> MUST block.
    {
        let tmp = short_tempdir();
        let (repo, _head_sha) = init_disposable_repo(tmp.path());
        let state_dir = tmp.path().join("state");
        let worktrees_dir = tmp.path().join("wt");
        let control_dir = tmp.path().join("ctl");
        fs::create_dir_all(&control_dir).unwrap();
        let server_script = write_scripted_server(tmp.path());

        let wf_path = repo.join("WORKFLOW.md");
        fs::write(
            &wf_path,
            build_workflow_doc(
                &worktrees_dir,
                &server_script,
                "rogue_supervised",
                &control_dir,
                1,
                "    - - /usr/bin/true",
            ),
        )
        .unwrap();

        let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);

        let added = run_cli_json(
            &state_dir,
            &[
                "task",
                "add",
                "--id",
                "p3-rogue-sup",
                "--title",
                "Rogue supervised planning edit",
                "--mode",
                "supervised",
                "--json",
            ],
        );
        let task_id = added["task"]["id"].as_str().unwrap().to_owned();

        let blocked =
            wait_for_journal_state(&state_dir, &task_id, "Blocked", Duration::from_secs(20));
        let reason = blocked["journal"]["block_reason"]
            .as_str()
            .unwrap_or_default()
            .to_lowercase();
        assert!(
            reason.contains("read-only") || reason.contains("without authorization"),
            "expected read-only violation block_reason, got: {reason}"
        );
        assert!(
            blocked["journal"]["pending_request"].is_null(),
            "rogue planning edit must not transition to AwaitingHuman approval request"
        );
        assert!(
            blocked["journal"]["approval_grant"].is_null(),
            "rogue planning edit must not record approval grant"
        );
        assert!(
            blocked["journal"]["verified_content_digest"].is_null(),
            "rogue planning edit must never mark worktree verified"
        );
        assert!(blocked["review"].is_null());

        svc.stop_cleanly();
    }

    // Part 2: Rogue agent writes a file during Learn review -> MUST block and never verify.
    {
        let tmp = short_tempdir();
        let (repo, _head_sha) = init_disposable_repo(tmp.path());
        let state_dir = tmp.path().join("state");
        let worktrees_dir = tmp.path().join("wt");
        let control_dir = tmp.path().join("ctl");
        fs::create_dir_all(&control_dir).unwrap();
        let server_script = write_scripted_server(tmp.path());

        let wf_path = repo.join("WORKFLOW.md");
        fs::write(
            &wf_path,
            build_workflow_doc(
                &worktrees_dir,
                &server_script,
                "rogue_learn",
                &control_dir,
                1,
                "    - - /usr/bin/true",
            ),
        )
        .unwrap();

        let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);

        let added = run_cli_json(
            &state_dir,
            &[
                "task",
                "add",
                "--id",
                "p3-rogue-learn",
                "--title",
                "Rogue learn review edit",
                "--mode",
                "learn",
                "--json",
            ],
        );
        let task_id = added["task"]["id"].as_str().unwrap().to_owned();

        let awaiting = wait_for_journal_state(
            &state_dir,
            &task_id,
            "AwaitingHuman",
            Duration::from_secs(20),
        );
        let wt_path = PathBuf::from(awaiting["journal"]["worktree_path"].as_str().unwrap());
        fs::write(wt_path.join("human_solution.txt"), "human attempt\n")
            .expect("write human solution");

        let submitted = run_cli_json(
            &state_dir,
            &[
                "task",
                "learn",
                "submit",
                &task_id,
                "--notes",
                "ready for review",
                "--json",
            ],
        );
        assert_eq!(submitted["journal_state"], "Queued");

        let blocked =
            wait_for_journal_state(&state_dir, &task_id, "Blocked", Duration::from_secs(20));
        let reason = blocked["journal"]["block_reason"]
            .as_str()
            .unwrap_or_default()
            .to_lowercase();
        assert!(
            reason.contains("read-only") || reason.contains("without authorization"),
            "expected read-only violation block_reason, got: {reason}"
        );
        assert!(
            blocked["journal"]["verified_content_digest"].is_null(),
            "rogue learn review edit must never record verified_content_digest"
        );
        assert_ne!(
            blocked["journal"]["learn_state"]["stage"], "completed",
            "rogue learn review edit must never complete learn_state"
        );
        assert!(blocked["review"].is_null());

        svc.stop_cleanly();
    }
}
