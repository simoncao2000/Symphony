#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use chrono::Utc;
use serde_json::Value;
use symphony_core::{
    ClaimRequest, Journal, OperatorRetryRequest, ProjectDb, ProviderId, QuotaGroupId,
    ResolvedRoute, RouteMatchRule, TrackerId, UsageSnapshot, Workflow,
};
use symphony_trackers::LocalTracker;
use tempfile::TempDir;

fn symphony_bin() -> &'static str {
    env!("CARGO_BIN_EXE_symphony")
}

fn short_tempdir() -> TempDir {
    let tmp_dir = Path::new("/tmp");
    if tmp_dir.is_dir()
        && let Ok(td) = tempfile::Builder::new().prefix("s6h-").tempdir_in(tmp_dir)
    {
        return td;
    }
    tempfile::tempdir().expect("tempdir")
}

fn run_cli_in(dir: &Path, state_dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
        .current_dir(dir)
        .arg("--state-dir")
        .arg(state_dir)
        .args(args)
        .output()
        .expect("run symphony cli")
}

fn run_cli_json_in(dir: &Path, state_dir: &Path, args: &[&str]) -> Value {
    let out = run_cli_in(dir, state_dir, args);
    assert!(
        out.status.success(),
        "cli {:?} failed: stdout={} stderr={}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("parse cli json")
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

fn init_disposable_repo(root: &Path) -> PathBuf {
    let repo = root.join("repo");
    fs::create_dir_all(&repo).unwrap();
    git_cmd(&repo, &["init", "-q", "-b", "main"]);
    fs::write(repo.join("README.md"), "# Phase 6H Repo\n").unwrap();
    git_cmd(&repo, &["add", "README.md"]);
    git_cmd(&repo, &["commit", "-q", "-m", "initial commit"]);
    repo
}

struct ServiceGuard {
    repo_dir: PathBuf,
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
            repo_dir: repo_dir.to_path_buf(),
            state_dir: state_dir.to_path_buf(),
            child: Some(child),
        };
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            let out = run_cli_in(repo_dir, state_dir, &["status", "--json"]);
            if out.status.success()
                && let Ok(val) = serde_json::from_slice::<Value>(&out.stdout)
                && val["service_running"] == Value::Bool(true)
            {
                return guard;
            }
            thread::sleep(Duration::from_millis(50));
        }
        panic!("service did not become ready within 15s");
    }

    fn stop_cleanly(&mut self) {
        let out = run_cli_in(&self.repo_dir, &self.state_dir, &["stop", "--json"]);
        assert!(
            out.status.success(),
            "stop failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        if let Some(mut child) = self.child.take() {
            let status = child.wait().expect("wait symphony start");
            assert!(status.success(), "symphony start exited with {status:?}");
        }
    }
}

impl Drop for ServiceGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = run_cli_in(&self.repo_dir, &self.state_dir, &["stop", "--json"]);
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

fn wait_for_task_state_and_gen(
    repo_dir: &Path,
    state_dir: &Path,
    task_id: &str,
    expected_state: &str,
    min_generation: u64,
    timeout: Duration,
) -> Value {
    let deadline = Instant::now() + timeout;
    let mut last = Value::Null;
    while Instant::now() < deadline {
        let show = run_cli_json_in(repo_dir, state_dir, &["task", "show", task_id, "--json"]);
        let st = show["journal_state"].as_str().unwrap_or("");
        let gen_num = show["journal"]["current_generation"].as_u64().unwrap_or(0);
        if st == expected_state && gen_num >= min_generation {
            return show;
        }
        last = show;
        thread::sleep(Duration::from_millis(100));
    }
    panic!(
        "timed out waiting for task {task_id} to reach {expected_state} (gen>={min_generation}); last={last}"
    );
}

#[tokio::test]
async fn phase6h_stage_usage_and_chain_totals_json_and_human_output() {
    let tmp = short_tempdir();
    let repo_dir = init_disposable_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&state_dir).unwrap();

    let workflow_path = repo_dir.join("WORKFLOW.md");
    let wf_content = r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-phase6h-cli
  base_ref: refs/heads/main
polling:
  interval_seconds: 1
agent:
  max_concurrent_agents: 2
  max_turns: 4
  max_task_turns: 10
  max_failure_retries: 3
  retry_base_backoff_seconds: 1
  retry_max_backoff_seconds: 5
  inactivity_timeout_seconds: 30
  task_timeout_seconds: 600
providers:
  codex:
    command: ["/usr/bin/true"]
    account_class: chatgpt
    model: gpt-6.2-sol
    effort: high
    profile: symphony-worktree
    approval_policy: on-request
    authorized: true
    quota_group: openai-pool
  opencode:
    command: ["/usr/bin/true"]
    account_class: free
    model: opencode/deepseek-v4.1-flash-free
    profile: symphony-worktree
    approval_policy: on-request
    authorized: true
    quota_group: opencode-free
routing:
  default_provider: codex
verification:
  commands:
    - ["/usr/bin/true"]
---
Solve {{ issue.title }}.
"#;
    fs::write(&workflow_path, wf_content).unwrap();
    let workflow = Workflow::load(&workflow_path).unwrap();

    // Create a 2-step 6G plan chain offline via `symphony run --plan`.
    let plan_path = tmp.path().join("plan.md");
    fs::write(
        &plan_path,
        "# Two-step chain\n\n## Step one\nImplement part one.\n\n## Step two\nImplement part two.\n",
    )
    .unwrap();
    let plan_json = run_cli_json_in(
        &repo_dir,
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--id",
            "chain-6h",
            "--json",
        ],
    );
    let subtasks = plan_json["subtasks"].as_array().unwrap();
    assert_eq!(subtasks.len(), 2);
    let t1_id = subtasks[0]["id"].as_str().unwrap().to_owned();
    let t2_id = subtasks[1]["id"].as_str().unwrap().to_owned();

    // Populate staged usage across initial, retry, rework on subtask 1, and unknown usage on subtask 2.
    let db = ProjectDb::open(state_dir.join("symphony.db")).unwrap();
    let tracker = LocalTracker::new(db.clone()).unwrap();
    let journal = Journal::new(db).unwrap();
    let tracker_id = TrackerId::new("local").unwrap();
    let now = Utc::now();
    let codex_id = ProviderId::new("codex").unwrap();
    let opencode_id = ProviderId::new("opencode").unwrap();
    let openai_group: QuotaGroupId = "openai-pool".parse().unwrap();
    let opencode_group: QuotaGroupId = "opencode-free".parse().unwrap();
    let route_codex = ResolvedRoute {
        provider: codex_id.clone(),
        matched_rule: RouteMatchRule::ProjectDefault,
        model: None,
        account_class: None,
        effort: None,
        profile: None,
    };

    let task1 = tracker.get_task(&t1_id).await.unwrap();
    // Initial attempt -> 150 tokens
    let c1 = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker_id.clone(),
                task_id: task1.id.clone(),
                expected_tracker_revision: task1.revision,
                expected_retry_generation: None,
                required_labels: Vec::new(),
                workflow_digest: workflow.digest.clone(),
                max_task_turns: 10,
                task_timeout_seconds: 600,
                resolved_route: Some(route_codex.clone()),
                now,
            },
            None,
        )
        .await
        .unwrap();
    journal
        .record_routed_thread_usage(
            &tracker_id,
            &task1.id,
            "t1-init",
            UsageSnapshot {
                input_tokens: Some(90),
                output_tokens: Some(60),
                total_tokens: Some(150),
            },
            Some((&codex_id, Some(&openai_group))),
            now,
        )
        .await
        .unwrap();
    // Verification fail -> retry attempt -> 250 tokens
    journal
        .enter_verifying(&tracker_id, &task1.id, c1.generation, None, now)
        .await
        .unwrap();
    journal
        .record_verification_failure(
            &tracker_id,
            &task1.id,
            c1.generation,
            "failed check".to_owned(),
            "fix the check".to_owned(),
            3,
            1,
            5,
            10,
            600,
            50,
            None,
            now,
        )
        .await
        .unwrap();
    let retry_now = now + chrono::Duration::seconds(5);
    let c2 = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker_id.clone(),
                task_id: task1.id.clone(),
                expected_tracker_revision: task1.revision,
                expected_retry_generation: Some(c1.generation),
                required_labels: Vec::new(),
                workflow_digest: workflow.digest.clone(),
                max_task_turns: 10,
                task_timeout_seconds: 600,
                resolved_route: Some(route_codex.clone()),
                now: retry_now,
            },
            None,
        )
        .await
        .unwrap();
    journal
        .record_routed_thread_usage(
            &tracker_id,
            &task1.id,
            "t1-retry",
            UsageSnapshot {
                input_tokens: Some(150),
                output_tokens: Some(100),
                total_tokens: Some(250),
            },
            Some((&codex_id, Some(&openai_group))),
            retry_now,
        )
        .await
        .unwrap();
    // Pass verification -> HumanReview -> operator requested changes -> rework attempt -> 100 tokens
    journal
        .enter_verifying(&tracker_id, &task1.id, c2.generation, None, retry_now)
        .await
        .unwrap();
    journal
        .finish_verification(
            &tracker_id,
            &task1.id,
            c2.generation,
            "a".repeat(64),
            None,
            None,
            "ok".to_owned(),
            50,
            retry_now,
        )
        .await
        .unwrap();
    let rework_now = retry_now + chrono::Duration::seconds(5);
    journal
        .operator_retry(
            &tracker_id,
            &task1.id,
            OperatorRetryRequest {
                changes: Some("refine copy".to_owned()),
                ..Default::default()
            },
            None,
            rework_now,
        )
        .await
        .unwrap();
    journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker_id.clone(),
                task_id: task1.id.clone(),
                expected_tracker_revision: task1.revision,
                expected_retry_generation: None,
                required_labels: Vec::new(),
                workflow_digest: workflow.digest.clone(),
                max_task_turns: 10,
                task_timeout_seconds: 600,
                resolved_route: Some(route_codex.clone()),
                now: rework_now,
            },
            None,
        )
        .await
        .unwrap();
    journal
        .record_routed_thread_usage(
            &tracker_id,
            &task1.id,
            "t1-rework",
            UsageSnapshot {
                input_tokens: Some(60),
                output_tokens: Some(40),
                total_tokens: Some(100),
            },
            Some((&codex_id, Some(&openai_group))),
            rework_now,
        )
        .await
        .unwrap();

    // Subtask 2: unknown usage on initial stage (opencode)
    let task2 = tracker.get_task(&t2_id).await.unwrap();
    journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker_id.clone(),
                task_id: task2.id.clone(),
                expected_tracker_revision: task2.revision,
                expected_retry_generation: None,
                required_labels: Vec::new(),
                workflow_digest: workflow.digest.clone(),
                max_task_turns: 10,
                task_timeout_seconds: 600,
                resolved_route: Some(ResolvedRoute {
                    provider: opencode_id.clone(),
                    matched_rule: RouteMatchRule::TaskSelection,
                    model: None,
                    account_class: None,
                    effort: None,
                    profile: None,
                }),
                now: rework_now,
            },
            None,
        )
        .await
        .unwrap();
    journal
        .record_routed_thread_usage(
            &tracker_id,
            &task2.id,
            "t2-init",
            UsageSnapshot::unknown(),
            Some((&opencode_id, Some(&opencode_group))),
            rework_now,
        )
        .await
        .unwrap();

    // 1. Inspect subtask 1 via `task show --json`
    let show1 = run_cli_json_in(&repo_dir, &state_dir, &["task", "show", &t1_id, "--json"]);
    let stages1 = show1["stage_usage"].as_array().unwrap();
    assert_eq!(stages1.len(), 3);
    assert_eq!(stages1[0]["stage"], "initial");
    assert_eq!(stages1[0]["usage"]["known_total_tokens"], 150);
    assert_eq!(stages1[0]["by_provider"][0]["provider"], "codex");
    assert_eq!(stages1[1]["stage"], "retry");
    assert_eq!(stages1[1]["usage"]["known_total_tokens"], 250);
    assert_eq!(stages1[2]["stage"], "rework");
    assert_eq!(stages1[2]["usage"]["known_total_tokens"], 100);

    // Chain totals exposed on subtask 1 (and preserve unknown from subtask 2 -> partial coverage!)
    assert_eq!(show1["chain_usage"]["task_count"], 2);
    assert_eq!(show1["chain_usage"]["usage"]["known_total_tokens"], 500);
    assert_eq!(show1["chain_usage"]["usage"]["has_unknown_usage"], true);
    assert_eq!(show1["chain_usage"]["usage"]["coverage"], "partial");

    // 2. Inspect subtask 2 via `task show --json`: unknown stays unknown, chain_usage matches!
    let show2 = run_cli_json_in(&repo_dir, &state_dir, &["task", "show", &t2_id, "--json"]);
    let stages2 = show2["stage_usage"].as_array().unwrap();
    assert_eq!(stages2.len(), 1);
    assert_eq!(stages2[0]["stage"], "initial");
    assert_eq!(stages2[0]["usage"]["coverage"], "unknown");
    assert_eq!(stages2[0]["usage"]["display"], "unknown");
    assert_eq!(show2["chain_usage"]["task_count"], 2);
    assert_eq!(show2["chain_usage"]["usage"]["known_total_tokens"], 500);
    assert_eq!(show2["chain_usage"]["usage"]["coverage"], "partial");

    // 3. Human output for `task show`
    let human_show1 = run_cli_in(&repo_dir, &state_dir, &["task", "show", &t1_id]);
    assert!(human_show1.status.success());
    let human_text = String::from_utf8(human_show1.stdout).unwrap();
    assert!(human_text.contains("usage_by_stage:"), "{human_text}");
    assert!(human_text.contains("initial: 150 tokens"), "{human_text}");
    assert!(human_text.contains("retry: 250 tokens"), "{human_text}");
    assert!(human_text.contains("rework: 100 tokens"), "{human_text}");
    assert!(
        human_text.contains("chain_usage (2 tasks): 500 known (+ unknown)"),
        "{human_text}"
    );

    // 4. `status --json` and human `status` expose per-stage totals
    let status_json = run_cli_json_in(&repo_dir, &state_dir, &["status", "--json"]);
    let status_stages = status_json["usage_by_stage"].as_array().unwrap();
    assert_eq!(status_stages.len(), 3);
    assert_eq!(status_stages[0]["stage"], "initial");
    assert_eq!(status_stages[0]["task_count"], 2);
    assert_eq!(status_stages[0]["usage"]["known_total_tokens"], 150);
    assert_eq!(status_stages[0]["usage"]["coverage"], "partial");
    assert_eq!(status_stages[1]["stage"], "retry");
    assert_eq!(status_stages[1]["usage"]["known_total_tokens"], 250);
    assert_eq!(status_stages[2]["stage"], "rework");
    assert_eq!(status_stages[2]["usage"]["known_total_tokens"], 100);

    let status_human = run_cli_in(&repo_dir, &state_dir, &["status"]);
    assert!(status_human.status.success());
    let status_text = String::from_utf8(status_human.stdout).unwrap();
    assert!(
        status_text.contains("stage initial: 150 known (+ unknown)"),
        "{status_text}"
    );
    assert!(
        status_text.contains("stage retry: 250 tokens"),
        "{status_text}"
    );
    assert!(
        status_text.contains("stage rework: 100 tokens"),
        "{status_text}"
    );
}

#[test]
fn phase6h_verification_evidence_reuse_hit_and_non_reuse_cases() {
    let tmp = short_tempdir();
    let repo_dir = init_disposable_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let wt_root = tmp.path().join("worktrees");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&wt_root).unwrap();

    // Scripted Codex App Server: writes feature.txt="v1" & check_state.txt="PASS" unless
    // prompt contains "NO_CHANGE_REWORK", in which case it leaves the worktree untouched.
    let agent_py = tmp.path().join("reuse_agent.py");
    fs::write(
        &agent_py,
        r#"import json, os, pathlib, sys
cwd = pathlib.Path(os.getcwd())
home = pathlib.Path(os.environ.get("CODEX_HOME", os.environ.get("HOME", "/tmp")))
expected_id = 0

def send(frame):
    print(json.dumps(frame), flush=True)

def read_msg():
    line = sys.stdin.readline()
    return json.loads(line) if line else None

def read(method):
    global expected_id
    req = read_msg()
    assert req is not None and req["method"] == method, (method, req)
    if method == "initialized":
        return None
    expected_id += 1
    return req["params"]

def reply(payload):
    send({"id": expected_id - 1, "result": payload})

def notify(method, payload):
    send({"method": method, "params": payload})

read("initialize"); reply({"codexHome": str(home)})
read("initialized")
read("account/read"); reply({"account": {"type": "chatgpt"}, "requiresOpenaiAuth": True})
read("model/list"); reply({"data": [{"id": "m-1", "model": "gpt-6.2-sol", "supportedReasoningEfforts": [{"reasoningEffort": "high"}]}], "nextCursor": None})
read("account/rateLimits/read"); reply({"rateLimits": {"primary": {"usedPercent": 5, "resetsAt": None}, "secondary": None}})

nxt = read_msg()
if nxt is None:
    sys.exit(0)
assert nxt["method"] == "thread/start"
expected_id += 1
p = nxt["params"]
tid = f"thr-reuse-{os.getpid()}"
tobj = {"id": tid, "cwd": p["cwd"], "ephemeral": p["ephemeral"], "modelProvider": p["modelProvider"]}
reply({
    "approvalPolicy": p["approvalPolicy"], "cwd": p["cwd"], "model": p["model"],
    "modelProvider": p["modelProvider"], "reasoningEffort": p["config"]["model_reasoning_effort"],
    "sandbox": {"type": "workspaceWrite", "writableRoots": [], "networkAccess": True, "excludeTmpdirEnvVar": True, "excludeSlashTmp": True},
    "thread": tobj,
})
notify("thread/started", {"thread": tobj})

while True:
    req = read_msg()
    if req is None:
        sys.exit(0)
    if req["method"] == "turn/start":
        expected_id += 1
        turn_id = f"turn-{os.getpid()}"
        text = req["params"]["input"][0]["text"]
        reply({"turn": {"id": turn_id, "status": "inProgress", "items": [], "error": None}})
        if "NO_CHANGE_REWORK" not in text:
            (cwd / "feature.txt").write_text("v1\n")
            (cwd / "check_state.txt").write_text("PASS\n")
        u = {"inputTokens": 100, "outputTokens": 50, "totalTokens": 150, "cachedInputTokens": 0, "reasoningOutputTokens": 0}
        notify("thread/tokenUsage/updated", {"threadId": tid, "turnId": turn_id, "tokenUsage": {"total": u, "last": u}})
        notify("item/completed", {"threadId": tid, "turnId": turn_id, "completedAtMs": 1, "item": {"type": "agentMessage", "id": "i1", "phase": "final_answer", "text": json.dumps({"status": "ready_for_review", "summary": "done"})}})
        notify("turn/completed", {"threadId": tid, "turn": {"id": turn_id, "status": "completed", "items": [], "itemsView": "notLoaded", "error": None}})
"#,
    )
    .unwrap();

    // Verifier script that increments a counter file on EVERY execution.
    let counter_file = tmp.path().join("verify.count");
    let verifier_sh = tmp.path().join("verify.sh");
    fs::write(
        &verifier_sh,
        format!(
            "#!/bin/sh\nset -eu\ncount=0\nif [ -f \"{0}\" ]; then count=\"$(cat \"{0}\")\"; fi\ncount=$((count + 1))\nprintf '%s' \"$count\" > \"{0}\"\nif [ \"$(cat check_state.txt 2>/dev/null)\" = \"PASS\" ]; then\n  echo \"verify pass #$count\"\n  exit 0\nelse\n  echo \"verify fail #$count\"\n  exit 1\nfi\n",
            counter_file.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&verifier_sh, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let read_verify_count = || -> u64 {
        fs::read_to_string(&counter_file)
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0)
    };

    let write_workflow = |extra_arg: Option<&str>| -> PathBuf {
        let wf_path = repo_dir.join("WORKFLOW.md");
        let cmd_json = match extra_arg {
            Some(arg) => format!(
                "[\"/bin/sh\", {}, {}]",
                serde_json::to_string(&verifier_sh.to_string_lossy()).unwrap(),
                serde_json::to_string(arg).unwrap()
            ),
            None => format!(
                "[\"/bin/sh\", {}]",
                serde_json::to_string(&verifier_sh.to_string_lossy()).unwrap()
            ),
        };
        let md = format!(
            r#"---
tracker:
  kind: local
workspace:
  root: {}
  base_ref: refs/heads/main
polling:
  interval_seconds: 1
agent:
  max_concurrent_agents: 1
  max_turns: 4
  max_task_turns: 10
  max_failure_retries: 3
  retry_base_backoff_seconds: 1
  retry_max_backoff_seconds: 5
  inactivity_timeout_seconds: 30
  task_timeout_seconds: 600
providers:
  codex:
    command: ["python3", {}]
    account_class: chatgpt
    model: gpt-6.2-sol
    effort: high
    profile: symphony-worktree
    approval_policy: on-request
    authorized: true
routing:
  default_provider: codex
verification:
  commands:
    - {cmd_json}
  timeout_seconds: 60
---
Task: {{{{ issue.title }}}}.
"#,
            serde_json::to_string(&wt_root.to_string_lossy()).unwrap(),
            serde_json::to_string(&agent_py.to_string_lossy()).unwrap(),
        );
        fs::write(&wf_path, md).unwrap();
        wf_path
    };

    let wf_path = write_workflow(None);
    let mut service = ServiceGuard::spawn(&repo_dir, &state_dir, &wf_path);

    // Queue Task 1 and wait for HumanReview (gen 1).
    let added1 = run_cli_json_in(
        &repo_dir,
        &state_dir,
        &["task", "add", "--title", "Reuse task 1", "--json"],
    );
    let t1_id = added1["task"]["id"].as_str().unwrap().to_owned();
    let show1 = wait_for_task_state_and_gen(
        &repo_dir,
        &state_dir,
        &t1_id,
        "HumanReview",
        1,
        Duration::from_secs(20),
    );
    assert_eq!(read_verify_count(), 1, "initial verification must run once");
    assert_eq!(show1["review"]["passed"], true);
    assert_eq!(show1["review"]["reused_evidence"], false);
    let initial_cmd_digest = show1["review"]["verification_commands_digest"]
        .as_str()
        .expect("verification_commands_digest must be recorded")
        .to_owned();
    let wt1 = PathBuf::from(show1["journal"]["worktree_path"].as_str().unwrap());

    // HIT 1: `task verify` rerun on unchanged worktree & command set -> reuses passing evidence!
    let rerun = run_cli_json_in(&repo_dir, &state_dir, &["task", "verify", &t1_id, "--json"]);
    assert_eq!(
        read_verify_count(),
        1,
        "unchanged task verify MUST reuse passing evidence without re-running commands"
    );
    assert_eq!(rerun["journal_state"], "HumanReview");
    assert_eq!(rerun["review"]["passed"], true);
    assert_eq!(rerun["review"]["reused_evidence"], true);
    assert_eq!(rerun["review"]["reused_from_generation"], 1);
    let log_text = fs::read_to_string(state_dir.join("logs/symphony.log.jsonl")).unwrap();
    assert!(
        log_text.contains("verification_reused"),
        "expected verification_reused log entry in {log_text}"
    );
    let human_after_reuse = run_cli_in(&repo_dir, &state_dir, &["task", "show", &t1_id]);
    let human_str = String::from_utf8(human_after_reuse.stdout).unwrap();
    assert!(
        human_str.contains("reused=true (from_gen=1)"),
        "{human_str}"
    );

    // HIT 2: Retry/rework that produces NO changes -> reuses passing evidence!
    let _ = run_cli_json_in(
        &repo_dir,
        &state_dir,
        &[
            "task",
            "retry",
            &t1_id,
            "--changes",
            "NO_CHANGE_REWORK",
            "--json",
        ],
    );
    let show1_gen2 = wait_for_task_state_and_gen(
        &repo_dir,
        &state_dir,
        &t1_id,
        "HumanReview",
        2,
        Duration::from_secs(20),
    );
    assert_eq!(
        read_verify_count(),
        1,
        "no-change retry MUST reuse passing evidence without re-running commands"
    );
    assert_eq!(show1_gen2["review"]["passed"], true);
    assert_eq!(show1_gen2["review"]["reused_evidence"], true);
    assert_eq!(show1_gen2["review"]["reused_from_generation"], 1);

    // NON-REUSE 1: Different worktree content digest -> MUST re-run!
    fs::write(wt1.join("feature.txt"), "v2\n").unwrap();
    let after_edit = run_cli_json_in(&repo_dir, &state_dir, &["task", "verify", &t1_id, "--json"]);
    assert_eq!(
        read_verify_count(),
        2,
        "changed worktree digest MUST re-run verification"
    );
    assert_eq!(after_edit["review"]["passed"], true);
    assert_eq!(after_edit["review"]["reused_evidence"], false);

    // NON-REUSE 2: Different verification command set in WORKFLOW.md -> MUST re-run!
    let _ = write_workflow(Some("--changed-cmd-set"));
    // Wait until workflow reload updates the active workflow digest.
    let new_wf_digest = Workflow::load(&wf_path).unwrap().digest.as_str().to_owned();
    let reload_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < reload_deadline {
        let st = run_cli_json_in(&repo_dir, &state_dir, &["status", "--json"]);
        if st["workflow_digest"].as_str() == Some(new_wf_digest.as_str()) {
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    let after_cmd_change =
        run_cli_json_in(&repo_dir, &state_dir, &["task", "verify", &t1_id, "--json"]);
    assert_eq!(
        read_verify_count(),
        3,
        "changed verification command set MUST re-run verification"
    );
    assert_eq!(after_cmd_change["review"]["passed"], true);
    assert_eq!(after_cmd_change["review"]["reused_evidence"], false);
    assert_ne!(
        after_cmd_change["review"]["verification_commands_digest"]
            .as_str()
            .unwrap(),
        initial_cmd_digest
    );

    // NON-REUSE 3: Failing result MUST NEVER be reused!
    fs::write(wt1.join("check_state.txt"), "FAIL\n").unwrap();
    let fail1 = run_cli_json_in(&repo_dir, &state_dir, &["task", "verify", &t1_id, "--json"]);
    assert_eq!(read_verify_count(), 4);
    assert_eq!(fail1["review"]["passed"], false);
    assert_eq!(fail1["review"]["reused_evidence"], false);

    let fail2 = run_cli_json_in(&repo_dir, &state_dir, &["task", "verify", &t1_id, "--json"]);
    assert_eq!(
        read_verify_count(),
        5,
        "failing verification result MUST NEVER be reused"
    );
    assert_eq!(fail2["review"]["passed"], false);
    assert_eq!(fail2["review"]["reused_evidence"], false);

    // NON-REUSE 4: Passing evidence MUST NEVER be reused across different tasks!
    let added2 = run_cli_json_in(
        &repo_dir,
        &state_dir,
        &["task", "add", "--title", "Reuse task 2", "--json"],
    );
    let t2_id = added2["task"]["id"].as_str().unwrap().to_owned();
    let show2 = wait_for_task_state_and_gen(
        &repo_dir,
        &state_dir,
        &t2_id,
        "HumanReview",
        1,
        Duration::from_secs(20),
    );
    assert_eq!(
        read_verify_count(),
        6,
        "evidence MUST NEVER be reused across different tasks"
    );
    assert_eq!(show2["review"]["passed"], true);
    assert_eq!(show2["review"]["reused_evidence"], false);

    service.stop_cleanly();
}

#[test]
fn phase6h_bench_dry_run_produces_csv_and_summary() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let bench_dir = repo_root.join("fixtures/bench");
    let run_sh = bench_dir.join("run.sh");
    let summarize_sh = bench_dir.join("summarize.sh");

    let tmp = short_tempdir();
    let csv_path = tmp.path().join("bench_results.csv");

    for spec in ["01-count", "02-done", "03-filter-plan"] {
        for arm in ["symphony", "manual"] {
            let out = Command::new(&run_sh)
                .args([arm, spec])
                .env("BENCH_DRY_RUN", "1")
                .env("BENCH_RESULTS_CSV", &csv_path)
                .env("SYMPHONY_BIN", symphony_bin())
                .output()
                .expect("run bench harness dry run");
            assert!(
                out.status.success(),
                "bench dry run failed for arm={arm} spec={spec}: stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }
    }

    let csv_text = fs::read_to_string(&csv_path).unwrap();
    let lines: Vec<&str> = csv_text.lines().collect();
    assert_eq!(
        lines[0],
        "arm,spec,model,success,input_tokens,output_tokens,total_tokens,wall_seconds"
    );
    assert_eq!(lines.len(), 7, "expected header + 6 rows; got:\n{csv_text}");
    for row in &lines[1..] {
        let cols: Vec<&str> = row.split(',').collect();
        assert_eq!(cols.len(), 8, "malformed CSV row: {row}");
        assert_eq!(cols[2], "gpt-6.2-sol");
        assert_eq!(cols[3], "true", "dry-run row must succeed: {row}");
        let total: u64 = cols[6].parse().expect("numeric total_tokens in dry-run");
        assert!(total > 0, "expected positive tokens in row: {row}");
    }

    // Verify summarize.sh output for known tokens
    let sum_out = Command::new(&summarize_sh)
        .arg(&csv_path)
        .output()
        .expect("run summarize.sh");
    assert!(
        sum_out.status.success(),
        "summarize.sh failed: {}",
        String::from_utf8_lossy(&sum_out.stderr)
    );
    let summary = String::from_utf8(sum_out.stdout).unwrap();
    assert!(summary.contains("symphony"), "{summary}");
    assert!(summary.contains("manual"), "{summary}");
    assert!(summary.contains("3/3"), "{summary}");

    // Verify unknown token counts stay `unknown` (never coerced to 0) in summarize.sh
    let mut with_unknown = csv_text;
    with_unknown
        .push_str("t3-delegation,01-count,gpt-6.2-sol,true,unknown,unknown,unknown,12.50\n");
    fs::write(&csv_path, with_unknown).unwrap();
    let sum_unknown = Command::new(&summarize_sh)
        .arg(&csv_path)
        .output()
        .expect("run summarize.sh with unknown");
    assert!(sum_unknown.status.success());
    let summary_unk = String::from_utf8(sum_unknown.stdout).unwrap();
    assert!(
        summary_unk.contains("t3-delegation") && summary_unk.contains("unknown"),
        "expected unknown preserved for t3-delegation:\n{summary_unk}"
    );
}
