#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use tempfile::TempDir;

const SCRIPTED_SERVER: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/e_codex_stdio.py");

fn symphony_bin() -> &'static str {
    env!("CARGO_BIN_EXE_symphony")
}

fn short_tempdir() -> TempDir {
    let tmp_dir = Path::new("/tmp");
    if tmp_dir.is_dir()
        && let Ok(td) = tempfile::Builder::new().prefix("se-").tempdir_in(tmp_dir)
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
    fs::write(repo.join("README.md"), "# Disposable Repo\n").unwrap();
    git_cmd(&repo, &["add", "README.md"]);
    git_cmd(&repo, &["commit", "-q", "-m", "initial commit"]);
    let head = git_cmd(&repo, &["rev-parse", "HEAD"]);
    (repo, head)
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
    let deadline = Instant::now() + Duration::from_secs(10);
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
    panic!("symphony service did not become ready within 10s");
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

#[allow(clippy::too_many_arguments)]
fn write_e_workflow(
    dir: &Path,
    workspace_root: &Path,
    scenario: &str,
    control_dir: &Path,
    verification_yaml: &str,
    max_turns: u32,
    max_task_turns: u32,
    max_failure_retries: u32,
    retry_base_backoff_seconds: u64,
    inactivity_timeout_seconds: u64,
    poll_interval_seconds: u64,
) -> PathBuf {
    let python = fs::canonicalize("/usr/bin/python3").expect("canonical python3");
    let wf_path = dir.join("WORKFLOW.md");
    let content = format!(
        r#"---
tracker:
  kind: local
  required_labels: []
workspace:
  root: {}
  base_ref: refs/heads/main
polling:
  interval_seconds: {}
agent:
  max_concurrent_agents: 1
  max_concurrent_agents_by_state:
    Open: 1
  max_turns: {}
  max_task_turns: {}
  max_failure_retries: {}
  retry_base_backoff_seconds: {}
  retry_max_backoff_seconds: 10
  inactivity_timeout_seconds: {}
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
SECRET_PROMPT_SENTINEL_DO_NOT_LOG
Task {{{{ issue.identifier }}}}: {{{{ issue.title }}}}
Attempt: {{{{ attempt }}}}
"#,
        workspace_root.display(),
        poll_interval_seconds,
        max_turns,
        max_task_turns,
        max_failure_retries,
        retry_base_backoff_seconds,
        inactivity_timeout_seconds,
        python.display(),
        SCRIPTED_SERVER,
        scenario,
        control_dir.display(),
        python.display(),
        verification_yaml,
    );
    fs::write(&wf_path, content).expect("write workflow");
    wf_path
}

fn read_counter(control_dir: &Path, name: &str) -> u64 {
    let path = control_dir.join(format!("{name}.count"));
    fs::read_to_string(path)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

#[test]
fn e1_dependency_verified_review_and_unblocking() {
    let tmp = short_tempdir();
    let (repo, head_sha) = init_disposable_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let worktrees_dir = tmp.path().join("wt");
    let control_dir = tmp.path().join("ctl");
    let wf = write_e_workflow(
        tmp.path(),
        &worktrees_dir,
        "write_ready",
        &control_dir,
        "    - - /bin/sh\n      - -c\n      - test -f deliverable-1.txt || test -f deliverable-2.txt",
        4,
        8,
        2,
        1,
        30,
        30,
    );

    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf);

    // Add T1 and dependent T2.
    let t1 = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "e1-t1",
            "--title",
            "First task",
            "--json",
        ],
    );
    let t1_id = t1["task"]["id"].as_str().unwrap().to_owned();
    let t2 = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "e1-t2",
            "--title",
            "Dependent second task",
            "--depends-on",
            &t1_id,
            "--json",
        ],
    );
    let t2_id = t2["task"]["id"].as_str().unwrap().to_owned();

    // T1 reaches verified HumanReview.
    let t1_show =
        wait_for_journal_state(&state_dir, &t1_id, "HumanReview", Duration::from_secs(20));
    assert!(t1_show["journal"]["worktree_path"].as_str().is_some());
    assert!(t1_show["journal"]["evidence_path"].as_str().is_some());
    assert_eq!(t1_show["review"]["passed"], true);
    assert_eq!(t1_show["review"]["pinned_base_commit"], head_sha);
    assert_eq!(
        t1_show["review"]["worktree_content_digest"],
        t1_show["journal"]["verified_content_digest"]
    );
    let untracked = t1_show["review"]["untracked_files"].as_array().unwrap();
    assert!(
        untracked
            .iter()
            .any(|v| v.as_str() == Some("deliverable-1.txt")),
        "expected deliverable-1.txt in untracked_files: {untracked:?}"
    );
    let inventory = t1_show["review"]["change_inventory"].as_array().unwrap();
    assert!(
        inventory
            .iter()
            .any(|e| e["path"] == "deliverable-1.txt" && e["is_untracked"] == true),
        "expected deliverable-1.txt in change_inventory: {inventory:?}"
    );

    // T2 MUST remain idle (Queued, 0 attempts) until operator marks T1 Done.
    thread::sleep(Duration::from_millis(300));
    let t2_idle = run_cli_json(&state_dir, &["task", "show", &t2_id, "--json"]);
    assert_eq!(t2_idle["journal_state"], "Queued");
    assert!(t2_idle["journal"].is_null());
    assert_eq!(read_counter(&control_dir, "session"), 1);

    // Mark T1 Done -> T2 dispatches and reaches verified HumanReview!
    let t1_done = run_cli_json(&state_dir, &["task", "done", &t1_id, "--json"]);
    assert_eq!(t1_done["journal_state"], "Done");
    assert_eq!(t1_done["task"]["state"], "Done");

    let t2_show =
        wait_for_journal_state(&state_dir, &t2_id, "HumanReview", Duration::from_secs(20));
    assert_eq!(t2_show["review"]["passed"], true);
    assert!(
        t2_show["review"]["untracked_files"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some("deliverable-2.txt"))
    );
    assert_eq!(read_counter(&control_dir, "session"), 2);

    svc.stop_cleanly();
}

#[test]
fn auto_mode_declines_native_approval_and_continues_to_review() {
    let tmp = short_tempdir();
    let (repo, _) = init_disposable_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let control_dir = tmp.path().join("ctl");
    let wf = write_e_workflow(
        tmp.path(),
        &tmp.path().join("wt"),
        "approval_then_write",
        &control_dir,
        "    - - /bin/sh\n      - -c\n      - test -f deliverable-1.txt",
        4,
        8,
        0,
        1,
        30,
        30,
    );
    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf);
    let added = run_cli_json(
        &state_dir,
        &["task", "add", "--title", "Escalating task", "--json"],
    );
    let id = added["task"]["id"].as_str().unwrap().to_owned();

    let shown = wait_for_journal_state(&state_dir, &id, "HumanReview", Duration::from_secs(20));
    assert_eq!(shown["journal"]["effective_mode"], "auto");
    assert!(shown["journal"]["pending_request"].is_null());
    assert_eq!(shown["review"]["passed"], true);
    let replies = fs::read_to_string(control_dir.join("approval_replies.jsonl")).unwrap();
    let reply: Value = serde_json::from_str(replies.trim()).unwrap();
    assert_eq!(reply["result"], serde_json::json!({"decision": "decline"}));
    assert_eq!(read_counter(&control_dir, "session"), 1);
    svc.stop_cleanly();
    let logs = fs::read_to_string(state_dir.join("logs/symphony.log.jsonl")).unwrap();
    assert!(
        logs.lines().any(|line| line.contains("approval_declined")
            && line.contains("item/commandExecution/requestApproval")),
        "decline must be logged with the native action: {logs}"
    );
}

#[test]
fn supervised_mode_still_pauses_on_native_approval() {
    let tmp = short_tempdir();
    let (repo, _) = init_disposable_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let control_dir = tmp.path().join("ctl");
    let wf = write_e_workflow(
        tmp.path(),
        &tmp.path().join("wt"),
        "approval_then_write",
        &control_dir,
        "    - - /bin/sh\n      - -c\n      - test -f deliverable-1.txt",
        4,
        8,
        0,
        1,
        30,
        30,
    );
    // Skip the read-only planning stage so the native request arrives in a writable turn.
    let workflow = fs::read_to_string(&wf).unwrap().replacen(
        "verification:\n",
        "interaction:\n  consequential_actions: [command]\nverification:\n",
        1,
    );
    fs::write(&wf, workflow).unwrap();
    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf);
    let added = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--title",
            "Escalating task",
            "--mode",
            "supervised",
            "--json",
        ],
    );
    let id = added["task"]["id"].as_str().unwrap().to_owned();

    let shown = wait_for_journal_state(&state_dir, &id, "AwaitingHuman", Duration::from_secs(20));
    let request = &shown["journal"]["pending_request"];
    assert_eq!(request["kind"], "approval");
    assert_eq!(request["status"], "pending");
    assert!(
        request["detail"]
            .as_str()
            .is_some_and(|detail| detail.contains("item/commandExecution/requestApproval")),
        "pending request must carry the native action: {request}"
    );
    svc.stop_cleanly();
}

#[test]
fn e2_verification_failure_feedback_blocked_tamper_refusal_verify_and_changes() {
    let tmp = short_tempdir();
    let (repo, _) = init_disposable_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let worktrees_dir = tmp.path().join("wt");
    let control_dir = tmp.path().join("ctl");

    // Verifier prints a synthetic credential on failure and exits 42 when check_state.txt != PASS.
    let verifier_script = tmp.path().join("verify_check.sh");
    fs::write(
        &verifier_script,
        "#!/bin/sh\nif [ \"$(cat check_state.txt 2>/dev/null)\" = \"PASS\" ]; then\n  echo \"verify ok\"\n  exit 0\nelse\n  echo \"check failed with OPENAI_API_KEY=sk-proj-verifysecret999999\"\n  exit 42\nfi\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&verifier_script, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let verification_yaml = format!("    - - {}", verifier_script.display());
    let wf = write_e_workflow(
        tmp.path(),
        &worktrees_dir,
        "verify_fail_then_fix",
        &control_dir,
        &verification_yaml,
        4,
        10,
        2,
        1,
        30,
        30,
    );

    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf);

    // 1. Verifier fails first (exit 42), then succeeds after correction using bounded redacted feedback.
    let t1 = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "e2-fix",
            "--title",
            "Fail then fix",
            "--json",
        ],
    );
    let t1_id = t1["task"]["id"].as_str().unwrap().to_owned();

    let t1_review =
        wait_for_journal_state(&state_dir, &t1_id, "HumanReview", Duration::from_secs(25));
    assert_eq!(t1_review["journal"]["failure_count"], 1);
    assert_eq!(t1_review["review"]["passed"], true);
    let received_fb = fs::read_to_string(control_dir.join("received_feedback.txt"))
        .expect("agent should have received controller feedback");
    assert!(
        received_fb.contains("Controller feedback:"),
        "{received_fb}"
    );
    assert!(received_fb.contains("exit status 42"), "{received_fb}");
    assert!(
        received_fb.contains(verifier_script.to_str().unwrap()),
        "exact failing command must be in feedback: {received_fb}"
    );
    assert!(
        !received_fb.contains("sk-proj-verifysecret999999"),
        "verifier feedback must redact synthetic credential: {received_fb}"
    );

    // 2. Modify reviewed worktree contents -> `task done` MUST refuse!
    let wt_path = PathBuf::from(t1_review["journal"]["worktree_path"].as_str().unwrap());
    let old_digest = t1_review["journal"]["verified_content_digest"]
        .as_str()
        .unwrap()
        .to_owned();
    fs::write(
        wt_path.join("manual_edit.txt"),
        "edited after verification\n",
    )
    .unwrap();

    let done_refused = run_cli(&state_dir, &["task", "done", &t1_id, "--json"]);
    assert!(
        !done_refused.status.success(),
        "task done MUST refuse when worktree contents changed since verification"
    );
    let refused_stderr = String::from_utf8_lossy(&done_refused.stderr);
    assert!(
        refused_stderr.contains("changed") || refused_stderr.contains("worktree_changed"),
        "unexpected refusal message: {refused_stderr}"
    );

    // 3a. Failing `task verify` returns to HumanReview with failed check recorded and invalidates digest,
    // requiring another explicit passing `task verify` before `task done` succeeds (0 Codex launches).
    let sessions_before_verify = read_counter(&control_dir, "session");
    fs::write(wt_path.join("check_state.txt"), "FAIL\n").unwrap();
    let failed_verify = run_cli_json(&state_dir, &["task", "verify", &t1_id, "--json"]);
    assert_eq!(
        read_counter(&control_dir, "session"),
        sessions_before_verify,
        "failing task verify must launch ZERO Codex sessions"
    );
    assert_eq!(failed_verify["journal_state"], "HumanReview");
    assert_eq!(failed_verify["review"]["passed"], false);
    assert!(failed_verify["journal"]["verified_content_digest"].is_null());
    let done_after_failed_verify = run_cli(&state_dir, &["task", "done", &t1_id, "--json"]);
    assert!(
        !done_after_failed_verify.status.success(),
        "task done MUST refuse after a failed operator verify until another passing verify runs"
    );

    // 3b. Fix worktree contents and run `task verify` WITHOUT starting Codex (confirm 0 new agent sessions)!
    fs::write(wt_path.join("check_state.txt"), "PASS\n").unwrap();
    let verified = run_cli_json(&state_dir, &["task", "verify", &t1_id, "--json"]);
    assert_eq!(
        read_counter(&control_dir, "session"),
        sessions_before_verify,
        "task verify must launch ZERO Codex sessions"
    );
    assert_eq!(verified["journal_state"], "HumanReview");
    assert_eq!(verified["review"]["passed"], true);
    assert_eq!(verified["review"]["trigger"], "operator_verify");
    let new_digest = verified["journal"]["verified_content_digest"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(
        new_digest, old_digest,
        "fresh verify must update content_digest"
    );

    // 4. Exercise explicit `task retry --changes TEXT`, then accept freshly verified revision with `task done`.
    let retried = run_cli_json(
        &state_dir,
        &[
            "task",
            "retry",
            &t1_id,
            "--changes",
            "Add final note for reviewer",
            "--json",
        ],
    );
    assert_eq!(retried["journal_state"], "Queued");
    // Wait until a new generation finishes verification and returns to HumanReview.
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut after_changes = Value::Null;
    while Instant::now() < deadline {
        let v = run_cli_json(&state_dir, &["task", "show", &t1_id, "--json"]);
        if v["journal_state"] == "HumanReview"
            && v["journal"]["current_generation"].as_u64().unwrap_or(0)
                > verified["journal"]["current_generation"]
                    .as_u64()
                    .unwrap_or(0)
        {
            after_changes = v;
            break;
        }
        thread::sleep(Duration::from_millis(40));
    }
    assert_eq!(after_changes["journal_state"], "HumanReview");
    assert!(
        after_changes["review"]["untracked_files"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some("final_note.txt")),
        "agent should have acted on --changes feedback"
    );

    let done_ok = run_cli_json(&state_dir, &["task", "done", &t1_id, "--json"]);
    assert_eq!(done_ok["journal_state"], "Done");
    assert_eq!(done_ok["task"]["state"], "Done");

    svc.stop_cleanly();

    // 5. Repeatable verifier failure consumes failure retries and reaches Blocked.
    let tmp2 = short_tempdir();
    let (repo2, _) = init_disposable_repo(tmp2.path());
    let state_dir2 = tmp2.path().join("state");
    let wt_dir2 = tmp2.path().join("wt");
    let ctl_dir2 = tmp2.path().join("ctl");
    let wf2 = write_e_workflow(
        tmp2.path(),
        &wt_dir2,
        "always_fail_verify",
        &ctl_dir2,
        &verification_yaml,
        4,
        10,
        1, // 1 initial attempt + 1 failure retry -> Blocked on 2nd failure
        1,
        30,
        30,
    );
    let mut svc2 = ServiceGuard::spawn(&repo2, &state_dir2, &wf2);
    let t_blk = run_cli_json(
        &state_dir2,
        &[
            "task",
            "add",
            "--id",
            "e2-blk",
            "--title",
            "Always fail",
            "--json",
        ],
    );
    let t_blk_id = t_blk["task"]["id"].as_str().unwrap().to_owned();
    let blocked =
        wait_for_journal_state(&state_dir2, &t_blk_id, "Blocked", Duration::from_secs(25));
    assert_eq!(blocked["journal"]["failure_count"], 2);
    assert!(
        blocked["journal"]["block_reason"]
            .as_str()
            .unwrap()
            .contains("failure retry cap reached")
    );
    svc2.stop_cleanly();
}

#[test]
fn e3_continuation_recheck_budget_extension_replay_stall_and_flood_cancel() {
    // Part A: Same-session continuation (max_turns=2), 1s recheck (0 failure retries),
    // task-wide exhaustion at max_task_turns=4, revision-checked --add-turns replay protection.
    {
        let tmp = short_tempdir();
        let (repo, _) = init_disposable_repo(tmp.path());
        let state_dir = tmp.path().join("state");
        let wt_dir = tmp.path().join("wt");
        let ctl_dir = tmp.path().join("ctl");
        let wf = write_e_workflow(
            tmp.path(),
            &wt_dir,
            "continue_turns",
            &ctl_dir,
            "    - - /usr/bin/true",
            2, // max_turns per session
            4, // max_task_turns per task
            2,
            1,
            30,
            30,
        );
        let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf);
        let t = run_cli_json(
            &state_dir,
            &[
                "task",
                "add",
                "--id",
                "e3-cont",
                "--title",
                "Multi-turn task",
                "--json",
            ],
        );
        let tid = t["task"]["id"].as_str().unwrap().to_owned();

        let exhausted =
            wait_for_journal_state(&state_dir, &tid, "BudgetExhausted", Duration::from_secs(25));
        assert_eq!(exhausted["journal"]["task_turns_used"], 4);
        assert_eq!(
            exhausted["journal"]["failure_count"], 0,
            "1s continuation recheck must consume 0 failure retries"
        );

        // Verify turns 1 & 2 ran on the SAME thread_id, and turns 3 & 4 ran on a second thread_id.
        let turns_raw = fs::read_to_string(ctl_dir.join("turns.jsonl")).unwrap();
        let turns: Vec<Value> = turns_raw
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(
            turns.len(),
            4,
            "expected 4 turns before exhaustion: {turns:?}"
        );
        assert_eq!(turns[0]["thread_id"], turns[1]["thread_id"]);
        assert_eq!(turns[2]["thread_id"], turns[3]["thread_id"]);
        assert_ne!(turns[0]["thread_id"], turns[2]["thread_id"]);

        // Extend depleted allowance at expected revision, then replay that exact command.
        let rev = exhausted["task"]["revision"].as_u64().unwrap();
        let ext1 = run_cli_json(
            &state_dir,
            &[
                "task",
                "retry",
                &tid,
                "--add-turns",
                "2",
                "--expected-revision",
                &rev.to_string(),
                "--json",
            ],
        );
        assert_eq!(ext1["journal"]["extra_turns_allowance"], 2);

        let ext_replay = run_cli(
            &state_dir,
            &[
                "task",
                "retry",
                &tid,
                "--add-turns",
                "2",
                "--expected-revision",
                &rev.to_string(),
                "--json",
            ],
        );
        assert!(
            !ext_replay.status.success(),
            "replaying --add-turns at stale revision must fail"
        );

        // Task now completes on turn 5 -> HumanReview, with extra_turns_allowance still 2 (only 1 extension applied!).
        let review =
            wait_for_journal_state(&state_dir, &tid, "HumanReview", Duration::from_secs(20));
        assert_eq!(review["journal"]["extra_turns_allowance"], 2);
        assert_eq!(review["journal"]["task_turns_used"], 5);
        svc.stop_cleanly();
    }

    // Part B: Silence provider -> inactivity timeout triggers stall teardown & RetryWait/Blocked.
    {
        let tmp = short_tempdir();
        let (repo, _) = init_disposable_repo(tmp.path());
        let state_dir = tmp.path().join("state");
        let wt_dir = tmp.path().join("wt");
        let ctl_dir = tmp.path().join("ctl");
        let wf = write_e_workflow(
            tmp.path(),
            &wt_dir,
            "stall",
            &ctl_dir,
            "    - - /usr/bin/true",
            4,
            8,
            1,
            10,
            2, // 2-second inactivity timeout
            30,
        );
        let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf);
        let t = run_cli_json(
            &state_dir,
            &[
                "task",
                "add",
                "--id",
                "e3-stall",
                "--title",
                "Stalled task",
                "--json",
            ],
        );
        let tid = t["task"]["id"].as_str().unwrap().to_owned();
        let retry_wait =
            wait_for_journal_state(&state_dir, &tid, "RetryWait", Duration::from_secs(15));
        assert_eq!(retry_wait["journal"]["failure_count"], 1);
        assert!(
            retry_wait["journal"]["retry_reason"]
                .as_str()
                .unwrap_or("")
                .contains("stall")
        );
        svc.stop_cleanly();
    }

    // Part C: Flood progress output -> `task cancel` still takes effect promptly!
    {
        let tmp = short_tempdir();
        let (repo, _) = init_disposable_repo(tmp.path());
        let state_dir = tmp.path().join("state");
        let wt_dir = tmp.path().join("wt");
        let ctl_dir = tmp.path().join("ctl");
        let wf = write_e_workflow(
            tmp.path(),
            &wt_dir,
            "flood",
            &ctl_dir,
            "    - - /usr/bin/true",
            4,
            8,
            1,
            1,
            30,
            30,
        );
        let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf);
        let t = run_cli_json(
            &state_dir,
            &[
                "task",
                "add",
                "--id",
                "e3-flood",
                "--title",
                "Flood task",
                "--json",
            ],
        );
        let tid = t["task"]["id"].as_str().unwrap().to_owned();
        wait_for_journal_state(&state_dir, &tid, "Running", Duration::from_secs(15));
        thread::sleep(Duration::from_millis(200)); // let flood ramp up

        let cancel_start = Instant::now();
        let _ = run_cli_json(
            &state_dir,
            &[
                "task",
                "cancel",
                &tid,
                "--reason",
                "flood cancel test",
                "--json",
            ],
        );
        let canceled =
            wait_for_journal_state(&state_dir, &tid, "Canceled", Duration::from_secs(10));
        assert_eq!(canceled["task"]["state"], "Canceled");
        assert!(
            cancel_start.elapsed() < Duration::from_secs(8),
            "cancellation during progress flood took too long: {:?}",
            cancel_start.elapsed()
        );
        svc.stop_cleanly();
    }
}

#[test]
fn e4_full_cli_surface_offline_status_unknown_usage_cooldown_and_redaction() {
    let tmp = short_tempdir();
    let (repo, _) = init_disposable_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let wt_dir = tmp.path().join("wt");
    let ctl_dir = tmp.path().join("ctl");

    // 1. Offline status before service starts clearly labels last committed snapshot.
    let offline_before = run_cli_json(&state_dir, &["status", "--json"]);
    assert_eq!(offline_before["service_running"], false);
    assert_eq!(
        offline_before["snapshot_mode"],
        "offline_last_committed_snapshot"
    );

    // 2. Unknown usage + synthetic credential redaction across show/logs/evidence/file-log.
    let wf = write_e_workflow(
        tmp.path(),
        &wt_dir,
        "unknown_usage_and_secret",
        &ctl_dir,
        "    - - /bin/sh\n      - -c\n      - echo \"verifier ok Bearer verifier_bearer_99999\"",
        4,
        8,
        2,
        1,
        30,
        30,
    );
    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf);

    let t1 = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "e4-sec",
            "--title",
            "Secret & unknown usage",
            "--priority",
            "2",
            "--json",
        ],
    );
    let t1_id = t1["task"]["id"].as_str().unwrap().to_owned();
    let t2 = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "e4-can",
            "--title",
            "Priority & cancel",
            "--priority",
            "3",
            "--depends-on",
            &t1_id,
            "--json",
        ],
    );
    let t2_id = t2["task"]["id"].as_str().unwrap().to_owned();

    // Exercise `task list`, `task priority`, `task cancel`.
    let list_json = run_cli_json(&state_dir, &["task", "list", "--json"]);
    assert_eq!(list_json["tasks"].as_array().unwrap().len(), 2);
    let prio_json = run_cli_json(&state_dir, &["task", "priority", &t2_id, "1", "--json"]);
    assert_eq!(prio_json["task"]["priority"], 1);
    let cancel_json = run_cli_json(&state_dir, &["task", "cancel", &t2_id, "--json"]);
    assert_eq!(cancel_json["journal_state"], "Canceled");

    // Wait for T1 to reach HumanReview.
    let show_json =
        wait_for_journal_state(&state_dir, &t1_id, "HumanReview", Duration::from_secs(20));

    // Verify distinct unknown usage!
    assert_eq!(show_json["journal"]["usage"]["has_unknown_usage"], true);
    assert_eq!(show_json["journal"]["usage"]["known_total_tokens"], 0);

    // Exercise `task verify` and `task done` through the binary.
    let verified = run_cli_json(&state_dir, &["task", "verify", &t1_id, "--json"]);
    assert_eq!(verified["journal_state"], "HumanReview");
    let done = run_cli_json(&state_dir, &["task", "done", &t1_id, "--json"]);
    assert_eq!(done["journal_state"], "Done");

    // Verify `logs --json`, `task show --json`, evidence JSON, and rotating file log
    // redact ALL synthetic credentials and exclude full prompts!
    let logs_json = run_cli_json(&state_dir, &["logs", &t1_id, "--json"]);
    let logs_str = serde_json::to_string(&logs_json).unwrap();
    let show_str = serde_json::to_string(&show_json).unwrap();
    let ev_path = PathBuf::from(show_json["journal"]["evidence_path"].as_str().unwrap());
    let ev_str = fs::read_to_string(&ev_path).unwrap();
    let file_log_str = fs::read_to_string(state_dir.join("logs/symphony.log.jsonl")).unwrap();

    for (label, text) in [
        ("logs --json", &logs_str),
        ("task show --json", &show_str),
        ("evidence json", &ev_str),
        ("rotating file log", &file_log_str),
    ] {
        for forbidden in [
            "sk-proj-synthetic1234567890",
            "bearer_secret_xyz987",
            "ghp_githubpatsecret12345",
            "verifier_bearer_99999",
            "SECRET_PROMPT_SENTINEL_DO_NOT_LOG",
        ] {
            assert!(
                !text.contains(forbidden),
                "{label} leaked forbidden string `{forbidden}`:\n{text}"
            );
        }
    }
    assert!(
        logs_str.contains("[REDACTED]"),
        "expected [REDACTED] in logs: {logs_str}"
    );
    assert!(
        ev_str.contains("[REDACTED]"),
        "expected [REDACTED] in evidence: {ev_str}"
    );

    svc.stop_cleanly();

    // 3. Visible rate-limit cooldown in `status --json` (online AND offline).
    let tmp_rl = short_tempdir();
    let (repo_rl, _) = init_disposable_repo(tmp_rl.path());
    let state_rl = tmp_rl.path().join("state");
    let wt_rl = tmp_rl.path().join("wt");
    let ctl_rl = tmp_rl.path().join("ctl");
    let wf_rl = write_e_workflow(
        tmp_rl.path(),
        &wt_rl,
        "rate_limited",
        &ctl_rl,
        "    - - /usr/bin/true",
        4,
        8,
        2,
        1,
        30,
        30,
    );
    let mut svc_rl = ServiceGuard::spawn(&repo_rl, &state_rl, &wf_rl);
    let _ = run_cli_json(
        &state_rl,
        &[
            "task",
            "add",
            "--id",
            "e4-rl",
            "--title",
            "Rate limited task",
            "--json",
        ],
    );

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut status_rl = Value::Null;
    while Instant::now() < deadline {
        let st = run_cli_json(&state_rl, &["status", "--json"]);
        if st["provider_status"]["health"] == "rate_limited" {
            status_rl = st;
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(status_rl["provider_status"]["health"], "rate_limited");
    assert!(status_rl["provider_status"]["rate_limit_reset_at"].is_string());

    svc_rl.stop_cleanly();

    let offline_rl = run_cli_json(&state_rl, &["status", "--json"]);
    assert_eq!(offline_rl["service_running"], false);
    assert_eq!(
        offline_rl["snapshot_mode"],
        "offline_last_committed_snapshot"
    );
    assert_eq!(offline_rl["provider_status"]["health"], "rate_limited");
}

struct PlanFixture {
    _tmp: TempDir,
    repo: PathBuf,
    workflow: PathBuf,
    state: PathBuf,
    control: PathBuf,
    service: ServiceGuard,
    ids: Vec<String>,
}

impl PlanFixture {
    fn new(verifier: &str, retries: u32, backoff: u64) -> Self {
        let tmp = short_tempdir();
        let (repo, _) = init_disposable_repo(tmp.path());
        let state = tmp.path().join("state");
        let control = tmp.path().join("ctl");
        let verifier = verifier.replace("CONTROL", control.to_str().unwrap());
        let script = tmp.path().join("check.sh");
        fs::write(&script, verifier).unwrap();
        let workflow = write_e_workflow(
            tmp.path(),
            &tmp.path().join("wt"),
            "write_ready",
            &control,
            &format!("    - - /bin/sh\n      - {}", script.display()),
            4,
            12,
            retries,
            backoff,
            30,
            1,
        );
        let service = ServiceGuard::spawn(&repo, &state, &workflow);
        let plan = tmp.path().join("plan.md");
        fs::write(&plan, "## First\nA\n## Second\nB\n## Third\nC\n").unwrap();
        let split = run_cli_json(&state, &["run", "--plan", plan.to_str().unwrap(), "--json"]);
        let ids = split["subtasks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["id"].as_str().unwrap().to_owned())
            .collect();
        Self {
            _tmp: tmp,
            repo,
            workflow,
            state,
            control,
            service,
            ids,
        }
    }

    fn wait(&self, index: usize, state: &str) -> Value {
        wait_for_journal_state(
            &self.state,
            &self.ids[index],
            state,
            Duration::from_secs(30),
        )
    }

    fn kill_and_restart(&mut self) {
        let mut child = self.service.child.take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
        self.service = ServiceGuard::spawn(&self.repo, &self.state, &self.workflow);
    }
}

#[test]
fn stacked_plan_runs_to_one_review_and_retains_predecessors() {
    let mut plan = PlanFixture::new("test -f deliverable-1.txt", 0, 1);
    let last = plan.wait(2, "HumanReview");
    assert_eq!(read_counter(&plan.control, "session"), 3);
    let mut previous = git_cmd(&plan.repo, &["rev-parse", "HEAD"]);
    let listed = run_cli_json(&plan.state, &["task", "list", "--json"]);
    for (index, id) in plan.ids.iter().enumerate() {
        let shown = plan.wait(index, if index == 2 { "HumanReview" } else { "Done" });
        assert_eq!(
            shown["task"]["chain"],
            serde_json::json!({"index":index + 1, "count":3})
        );
        assert!(
            listed["tasks"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["task"]["id"] == *id && t["task"]["chain"] == shown["task"]["chain"])
        );
        assert_eq!(shown["review"]["pinned_base_commit"], previous);
        let branch = format!("refs/heads/symphony/{id}");
        previous = git_cmd(&plan.repo, &["rev-parse", &branch]);
        assert_eq!(shown["review"]["head_commit"], previous);
        let wt = Path::new(shown["journal"]["worktree_path"].as_str().unwrap());
        assert!(wt.is_dir());
        for n in 1..=index + 1 {
            assert_eq!(
                git_cmd(wt, &["show", &format!("HEAD:deliverable-{n}.txt")]),
                format!("completed turn {n}")
            );
        }
    }
    let evidence = PathBuf::from(last["journal"]["evidence_path"].as_str().unwrap());
    run_cli_json(&plan.state, &["task", "done", &plan.ids[2], "--json"]);
    assert!(evidence.is_file());
    for i in 0..3 {
        let task = plan.wait(i, "Done");
        assert!(!Path::new(task["journal"]["worktree_path"].as_str().unwrap()).exists());
        assert!(Path::new(task["journal"]["evidence_path"].as_str().unwrap()).exists());
    }
    plan.service.stop_cleanly();
}

#[test]
fn stacked_plan_pauses_at_failure_and_explicit_retry_resumes() {
    let mut plan = PlanFixture::new("test ! -f deliverable-2.txt || test -f CONTROL/allow", 0, 1);
    plan.wait(1, "Blocked");
    plan.wait(0, "Done");
    assert_eq!(
        plan.wait(2, "Queued")["task"]["dispatchability"]["status"],
        "ineligible"
    );
    fs::write(plan.control.join("allow"), "").unwrap();
    run_cli_json(&plan.state, &["task", "retry", &plan.ids[1], "--json"]);
    plan.wait(2, "HumanReview");
    assert_eq!(read_counter(&plan.control, "session"), 4);
    plan.service.stop_cleanly();
}

#[test]
fn stacked_plan_restarts_mid_chain_with_one_reserved_retry() {
    let mut plan = PlanFixture::new("test ! -f deliverable-2.txt || test -f CONTROL/allow", 1, 7);
    plan.wait(1, "RetryWait");
    let first = plan.wait(0, "Done");
    fs::write(plan.control.join("allow"), "").unwrap();
    plan.kill_and_restart();
    plan.wait(2, "HumanReview");
    let first_after = plan.wait(0, "Done");
    assert_eq!(first_after["task"]["revision"], first["task"]["revision"]);
    assert_eq!(
        first_after["journal"]["current_generation"],
        first["journal"]["current_generation"]
    );
    assert_eq!(plan.wait(1, "Done")["journal"]["current_generation"], 2);
    assert_eq!(read_counter(&plan.control, "session"), 4);
    plan.service.stop_cleanly();
}

#[test]
fn stacked_plan_canceled_predecessor_gates_successor() {
    let mut plan = PlanFixture::new("test ! -f deliverable-2.txt", 0, 1);
    plan.wait(1, "Blocked");
    run_cli_json(&plan.state, &["task", "cancel", &plan.ids[1], "--json"]);
    plan.kill_and_restart();
    plan.wait(1, "Canceled");
    let last = plan.wait(2, "Queued");
    assert_eq!(last["task"]["dispatchability"]["status"], "ineligible");
    assert_eq!(read_counter(&plan.control, "session"), 2);
    plan.service.stop_cleanly();
}

#[test]
fn init_creates_only_its_files_and_preserves_existing_state() {
    let tmp = short_tempdir();
    let repo = tmp.path().join("fresh");
    let init = |dir: &Path| {
        let out = Command::new(symphony_bin())
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .env("PATH", "/nonexistent")
            .arg("init")
            .arg(dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    init(&repo);
    let head = git_cmd(&repo, &["rev-parse", "HEAD"]);
    assert_eq!(
        git_cmd(&repo, &["ls-tree", "--name-only", "HEAD"]),
        "WORKFLOW.md"
    );
    assert!(init(&repo).contains("WORKFLOW.md already exists"));
    assert_eq!(git_cmd(&repo, &["rev-parse", "HEAD"]), head);

    let (existing, previous) = init_disposable_repo(tmp.path());
    init(&existing);
    assert_eq!(git_cmd(&existing, &["rev-parse", "HEAD"]), previous);
    assert!(existing.join("WORKFLOW.md").is_file());

    let staged = tmp.path().join("staged-workflow");
    fs::create_dir(&staged).unwrap();
    git_cmd(&staged, &["init", "-b", "main"]);
    fs::write(staged.join("WORKFLOW.md"), "staged contents").unwrap();
    git_cmd(&staged, &["add", "WORKFLOW.md"]);
    fs::remove_file(staged.join("WORKFLOW.md")).unwrap();
    thread::scope(|scope| {
        let parallel = scope.spawn(|| init(&staged));
        init(&staged);
        parallel.join().unwrap();
    });
    assert_eq!(
        git_cmd(&staged, &["show", ":WORKFLOW.md"]),
        "staged contents"
    );
    assert_eq!(git_cmd(&staged, &["rev-list", "--count", "HEAD"]), "1");
    assert!(git_cmd(&staged, &["show", "HEAD:WORKFLOW.md"]).contains("verification:"));

    for existing_workflow in [true, false] {
        let dir = tmp.path().join(format!("unborn-{existing_workflow}"));
        fs::create_dir(&dir).unwrap();
        git_cmd(&dir, &["init", "-b", "trunk"]);
        git_cmd(&dir, &["remote", "add", "origin", "file:///unused"]);
        fs::write(dir.join("staged"), "operator data").unwrap();
        git_cmd(&dir, &["add", "staged"]);
        if existing_workflow {
            fs::write(dir.join("WORKFLOW.md"), "existing workflow").unwrap();
        }
        init(&dir);
        assert_eq!(
            git_cmd(&dir, &["diff", "--cached", "--name-only"]),
            "staged"
        );
        assert_eq!(
            git_cmd(&dir, &["ls-tree", "--name-only", "HEAD"]),
            if existing_workflow { "" } else { "WORKFLOW.md" }
        );
        let contents = fs::read_to_string(dir.join("WORKFLOW.md")).unwrap();
        if existing_workflow {
            assert_eq!(contents, "existing workflow");
        } else {
            assert!(contents.contains("refs/heads/trunk"));
        }
        assert_eq!(
            git_cmd(&dir, &["remote", "get-url", "origin"]),
            "file:///unused"
        );
    }
}

#[test]
fn init_installs_neutral_preflight_valid_workflow_template() {
    let tmp = short_tempdir();
    let repo = tmp.path().join("neutral");
    let xdg_state = tmp.path().join("xdg-state");
    let out = Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
        .env("XDG_STATE_HOME", &xdg_state)
        .env_remove("SYMPHONY_STATE_DIR")
        .env("PATH", "/nonexistent")
        .arg("init")
        .arg(&repo)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let workflow_path = repo.join("WORKFLOW.md");
    let contents = fs::read_to_string(&workflow_path).unwrap();
    assert!(
        !contents.contains("cargo check"),
        "init template must not embed Rust-specific cargo check verification:\n{contents}"
    );
    assert!(
        !contents.contains("/Users/Shared/symphony-worktrees"),
        "init template must not hardcode /Users/Shared/symphony-worktrees:\n{contents}"
    );
    assert!(
        !contents.contains("symphony-worktree"),
        "init template must not embed Symphony's codex profile:\n{contents}"
    );

    let preflight = Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
        .env("XDG_STATE_HOME", &xdg_state)
        .env_remove("SYMPHONY_STATE_DIR")
        .arg("preflight")
        .arg("--workflow")
        .arg(&workflow_path)
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        preflight.status.success(),
        "preflight failed on init WORKFLOW.md: {}",
        String::from_utf8_lossy(&preflight.stderr)
    );
    let report: Value = serde_json::from_slice(&preflight.stdout).unwrap();
    assert_eq!(report["status"], "config_ok");
    let ws_root = Path::new(report["workspace_root"].as_str().unwrap());
    assert!(
        ws_root.starts_with(xdg_state.join("symphony")),
        "expected workspace.root under project state dir, got {}",
        ws_root.display()
    );

    // Ensure the placeholder verification command fails loudly rather than silently passing.
    let parsed = symphony_core::Workflow::load(&workflow_path).unwrap();
    let cmd = &parsed.config.verification.commands[0];
    let verify_out = Command::new(&cmd.argv[0])
        .args(&cmd.argv[1..])
        .output()
        .unwrap();
    assert!(
        !verify_out.status.success(),
        "init placeholder verification command must fail loudly rather than silently pass"
    );
}

/// Runs the CLI from inside `repo` with autostart enabled.
fn run_cli_autostart(repo: &Path, state_dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(symphony_bin())
        .env_remove("SYMPHONY_NO_AUTOSTART")
        .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
        .current_dir(repo)
        .arg("--state-dir")
        .arg(state_dir)
        .args(args)
        .output()
        .expect("run symphony cli")
}

fn started_pid(out: &std::process::Output) -> Option<u32> {
    let stderr = String::from_utf8_lossy(&out.stderr);
    let rest = stderr
        .split("Started Symphony service in the background (pid ")
        .nth(1)?;
    rest.split(')').next()?.parse().ok()
}

fn process_exists(pid: u32) -> bool {
    Command::new("/bin/kill")
        .args(["-0", &pid.to_string()])
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .success()
}

fn assert_process_gone(pid: u32) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while process_exists(pid) {
        assert!(
            Instant::now() < deadline,
            "service pid {pid} still exists (running or zombie) after stop"
        );
        thread::sleep(Duration::from_millis(50));
    }
    let group = Command::new("/usr/bin/pgrep")
        .args(["-g", &pid.to_string()])
        .output()
        .unwrap();
    assert!(
        group.stdout.is_empty(),
        "processes left in service group: {}",
        String::from_utf8_lossy(&group.stdout)
    );
}

fn autostart_fixture(tmp: &Path) -> (PathBuf, PathBuf) {
    let (repo, _) = init_disposable_repo(tmp);
    let workflow = write_e_workflow(
        &repo,
        &tmp.join("wt"),
        "write_ready",
        &tmp.join("ctl"),
        "    - - /bin/sh\n      - -c\n      - ls deliverable-*.txt",
        4,
        8,
        2,
        1,
        30,
        1,
    );
    // Omit workspace.root, as `symphony init` does, so the state-dir default applies.
    let text = fs::read_to_string(&workflow).unwrap();
    let portable: String = text
        .lines()
        .filter(|line| !line.starts_with("  root: "))
        .map(|line| format!("{line}\n"))
        .collect();
    assert_ne!(portable, text);
    fs::write(&workflow, portable).unwrap();
    (repo, tmp.join("state"))
}

#[test]
fn read_only_commands_do_not_autostart_the_service() {
    let tmp = short_tempdir();
    let (repo, state_dir) = autostart_fixture(tmp.path());
    for args in [
        &["status", "--json"][..],
        &["task", "list", "--json"],
        &["task", "show", "SYM-1", "--json"],
        &["logs", "SYM-1", "--json"],
    ] {
        let out = run_cli_autostart(&repo, &state_dir, args);
        assert!(started_pid(&out).is_none(), "{args:?} started the service");
    }
    assert!(!state_dir.join("ctl.sock").exists());
    assert!(!state_dir.join("logs/service.log").exists());
}

#[test]
fn run_autostarts_service_that_reaches_review_and_stop_leaves_no_process() {
    let tmp = short_tempdir();
    let (repo, state_dir) = autostart_fixture(tmp.path());

    let out = run_cli_autostart(
        &repo,
        &state_dir,
        &["run", "Write a deliverable", "--id", "auto-1", "--json"],
    );
    assert!(
        out.status.success(),
        "run failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice::<Value>(&out.stdout).expect("run --json stdout stays JSON");
    let pid = started_pid(&out).unwrap_or_else(|| {
        panic!(
            "run did not report a started service: {}",
            String::from_utf8_lossy(&out.stderr)
        )
    });
    assert!(state_dir.join("logs/service.log").is_file());

    // The service outlives the CLI that started it and runs the task to review.
    let shown =
        wait_for_journal_state(&state_dir, "auto-1", "HumanReview", Duration::from_secs(30));
    assert_eq!(shown["review"]["passed"], true);
    let worktree = shown["journal"]["worktree_path"].as_str().unwrap();
    assert!(
        Path::new(worktree).starts_with(fs::canonicalize(&state_dir).unwrap().join("worktrees")),
        "worktree {worktree} not under the state-dir default"
    );

    // A second mutation reuses the running service.
    let again = run_cli_autostart(&repo, &state_dir, &["task", "add", "--title", "Second"]);
    assert!(again.status.success());
    assert!(started_pid(&again).is_none());

    let stop = run_cli(&state_dir, &["stop", "--json"]);
    assert!(
        stop.status.success(),
        "stop failed: {}",
        String::from_utf8_lossy(&stop.stderr)
    );
    assert_process_gone(pid);

    // Opt-out keeps the command offline.
    let offline = Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .current_dir(&repo)
        .arg("--state-dir")
        .arg(&state_dir)
        .args(["task", "add", "--title", "Offline"])
        .output()
        .unwrap();
    assert!(offline.status.success());
    assert!(started_pid(&offline).is_none());
    assert!(!state_dir.join("ctl.sock").exists());
}

#[test]
fn concurrent_runs_start_exactly_one_service() {
    let tmp = short_tempdir();
    let (repo, state_dir) = autostart_fixture(tmp.path());

    let outs: Vec<_> = thread::scope(|scope| {
        let handles: Vec<_> = ["race-1", "race-2"]
            .map(|key| {
                let (repo, state_dir) = (&repo, &state_dir);
                scope.spawn(move || {
                    run_cli_autostart(
                        repo,
                        state_dir,
                        &["run", "Write a deliverable", "--id", key],
                    )
                })
            })
            .into_iter()
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    for out in &outs {
        assert!(
            out.status.success(),
            "run failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let pids: Vec<u32> = outs.iter().filter_map(started_pid).collect();
    assert_eq!(pids.len(), 1, "expected one started service, got {pids:?}");

    for key in ["race-1", "race-2"] {
        wait_for_journal_state(&state_dir, key, "HumanReview", Duration::from_secs(40));
    }
    assert!(run_cli(&state_dir, &["stop"]).status.success());
    assert_process_gone(pids[0]);
}

fn write_tracker_state(state_dir: &Path, kind: &str) {
    fs::create_dir_all(state_dir).unwrap();
    fs::write(
        state_dir.join("tracker-state.json"),
        format!(r#"{{"kind":"{kind}","tracker_id":"{kind}"}}"#),
    )
    .unwrap();
}

#[test]
fn stale_local_tracker_state_does_not_autostart_a_jira_workflow() {
    let tmp = short_tempdir();
    let (repo, state_dir) = autostart_fixture(tmp.path());
    write_tracker_state(&state_dir, "local");
    let workflow = repo.join("WORKFLOW.md");
    let text = fs::read_to_string(&workflow).unwrap();
    let jira = text.replace(
        "  kind: local\n  required_labels: []\n",
        "  kind: jira\n  required_labels: [symphony]\n  base_url: http://127.0.0.1:9\n  \
         project: ENG\n  email_env: TEST_JIRA_EMAIL\n  api_token_env: TEST_JIRA_API_TOKEN\n",
    );
    assert_ne!(jira, text);
    fs::write(&workflow, jira).unwrap();
    let kind = symphony_core::Workflow::load(&workflow)
        .unwrap()
        .config
        .tracker
        .kind;
    assert_eq!(kind, symphony_core::TrackerKind::Jira);

    let out = run_cli_autostart(&repo, &state_dir, &["task", "add", "--title", "Nope"]);
    assert!(
        started_pid(&out).is_none(),
        "Jira workflow autostarted: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!state_dir.join("ctl.sock").exists());
    assert!(!state_dir.join("logs/service.log").exists());
}

#[test]
fn stale_jira_tracker_state_still_autostarts_a_local_workflow() {
    let tmp = short_tempdir();
    let (repo, state_dir) = autostart_fixture(tmp.path());
    write_tracker_state(&state_dir, "jira");

    let out = run_cli_autostart(&repo, &state_dir, &["task", "add", "--title", "Local"]);
    assert!(
        out.status.success(),
        "task add failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let pid = started_pid(&out).unwrap_or_else(|| {
        panic!(
            "local workflow did not autostart: {}",
            String::from_utf8_lossy(&out.stderr)
        )
    });
    assert!(run_cli(&state_dir, &["stop"]).status.success());
    assert_process_gone(pid);
}

#[test]
fn relative_state_dir_from_subdirectory_is_shared_with_the_autostarted_service() {
    let tmp = short_tempdir();
    let (repo, _) = autostart_fixture(tmp.path());
    let sub = repo.join("sub");
    fs::create_dir_all(&sub).unwrap();
    let relative = Path::new("st");
    let state_dir = sub.join(relative);

    let out = run_cli_autostart(&sub, relative, &["task", "add", "--title", "Rel"]);
    assert!(
        out.status.success(),
        "task add failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let pid = started_pid(&out).unwrap_or_else(|| {
        panic!(
            "relative state dir did not autostart: {}",
            String::from_utf8_lossy(&out.stderr)
        )
    });
    assert!(
        state_dir.join("ctl.sock").exists(),
        "service socket not in CLI state dir"
    );
    assert!(state_dir.join("logs/service.log").is_file());
    assert!(
        !repo.join(relative).exists(),
        "service used repo-root-relative state dir"
    );

    let stop = Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .current_dir(&sub)
        .arg("--state-dir")
        .arg(relative)
        .arg("stop")
        .output()
        .unwrap();
    assert!(
        stop.status.success(),
        "stop failed: {}",
        String::from_utf8_lossy(&stop.stderr)
    );
    assert_process_gone(pid);
}
