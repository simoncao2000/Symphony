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
        && let Ok(td) = tempfile::Builder::new().prefix("p2-").tempdir_in(tmp_dir)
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
        Self::spawn_with_env(repo_dir, state_dir, workflow_path, &[], true)
    }

    fn spawn_with_env(
        repo_dir: &Path,
        state_dir: &Path,
        workflow_path: &Path,
        extra_env: &[(&str, &str)],
        wait_ready: bool,
    ) -> Self {
        let mut cmd = Command::new(symphony_bin());
        cmd.env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home");
        cmd.current_dir(repo_dir)
            .arg("--state-dir")
            .arg(state_dir)
            .args(["start", "--workflow", workflow_path.to_str().unwrap()])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        let child = cmd.spawn().expect("spawn symphony start");
        let guard = Self {
            state_dir: state_dir.to_path_buf(),
            child: Some(child),
        };
        if wait_ready {
            wait_for_service_ready(state_dir);
        }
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

    fn kill_abruptly(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().expect("SIGKILL symphony start");
            let _ = child.wait();
        }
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
    fs::write(repo.join("README.md"), "# Phase 2 Disposable Repo\n").unwrap();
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

fn wait_for_status<F>(state_dir: &Path, timeout: Duration, description: &str, pred: F) -> Value
where
    F: Fn(&Value) -> bool,
{
    let deadline = Instant::now() + timeout;
    let mut last = Value::Null;
    while Instant::now() < deadline {
        let out = run_cli(state_dir, &["status", "--json"]);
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
    panic!("status condition `{description}` not met within {timeout:?}; last={last}");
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

fn atomic_replace(target: &Path, content: &str) {
    let tmp_path = target.with_extension("md.tmp");
    fs::write(&tmp_path, content).expect("write temp workflow");
    fs::rename(&tmp_path, target).expect("atomic rename workflow");
}

fn read_counter(control_dir: &Path, name: &str) -> u64 {
    let path = control_dir.join(format!("{name}.count"));
    fs::read_to_string(path)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

#[allow(clippy::too_many_arguments)]
fn build_workflow_doc(
    workspace_root: &Path,
    scenario: &str,
    control_dir: &Path,
    model: &str,
    poll_interval_seconds: u64,
    max_failure_retries: u32,
    retry_base_backoff_seconds: u64,
    hooks_yaml: &str,
    prompt_extra: &str,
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
  interval_seconds: {}
agent:
  max_concurrent_agents: 1
  max_concurrent_agents_by_state:
    Open: 1
  max_turns: 4
  max_task_turns: 8
  max_failure_retries: {}
  retry_base_backoff_seconds: {}
  retry_max_backoff_seconds: 10
  inactivity_timeout_seconds: 30
  task_timeout_seconds: 300
{}codex:
  command:
    - {}
    - {}
    - {}
    - {}
    - {}
  account_class: chatgpt
  model: {}
  effort: high
  profile: symphony-worktree
  approval_policy: on-request
verification:
  commands:
    - - /usr/bin/true
  timeout_seconds: 30
---
Task {{{{ issue.identifier }}}}: {{{{ issue.title }}}}
Attempt: {{{{ attempt }}}}
{}
"#,
        workspace_root.display(),
        poll_interval_seconds,
        max_failure_retries,
        retry_base_backoff_seconds,
        hooks_yaml,
        python.display(),
        SCRIPTED_SERVER,
        scenario,
        control_dir.display(),
        python.display(),
        model,
        prompt_extra,
    )
}

#[test]
fn phase2_exit_check_two_tasks_hooks_reload_and_cleanup_after_restart() {
    let tmp = short_tempdir();
    let (repo, head_sha) = init_disposable_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let worktrees_dir = tmp.path().join("wt");
    let control_dir = tmp.path().join("ctl");
    fs::create_dir_all(&control_dir).unwrap();
    let hook_log = tmp.path().join("hooks.log");

    let hooks_yaml = format!(
        "hooks:\n  timeout_ms: 5000\n  after_create: |\n    printf 'after_create|%s|%s|%s|%s\\n' \"$SYMPHONY_TASK_ID\" \"$(pwd -P)\" \"$SYMPHONY_WORKTREE_PATH\" \"$SYMPHONY_PROFILE\" >> {}\n  before_run: |\n    printf 'before_run|%s|%s|%s|%s\\n' \"$SYMPHONY_TASK_ID\" \"$(pwd -P)\" \"$SYMPHONY_WORKTREE_PATH\" \"$SYMPHONY_PROFILE\" >> {}\n  after_run: |\n    printf 'after_run|%s|%s|%s|%s\\n' \"$SYMPHONY_TASK_ID\" \"$(pwd -P)\" \"$SYMPHONY_WORKTREE_PATH\" \"$SYMPHONY_PROFILE\" >> {}\n  before_remove: |\n    printf 'before_remove|%s|%s|%s|%s\\n' \"$SYMPHONY_TASK_ID\" \"$(pwd -P)\" \"$SYMPHONY_WORKTREE_PATH\" \"$SYMPHONY_PROFILE\" >> {}\n",
        hook_log.display(),
        hook_log.display(),
        hook_log.display(),
        hook_log.display(),
    );

    let wf_path = repo.join("WORKFLOW.md");
    let initial_doc = build_workflow_doc(
        &worktrees_dir,
        "gated_write_ready",
        &control_dir,
        "gpt-6.2-sol",
        30,
        2,
        1,
        &hooks_yaml,
        "INITIAL_PROMPT_V1",
    );
    fs::write(&wf_path, &initial_doc).unwrap();

    // Gate turn 1 so Task 1 stays actively running while we exercise all three reload scenarios.
    fs::write(control_dir.join("gate-1.enabled"), "1\n").unwrap();

    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);

    let initial_status = run_cli_json(&state_dir, &["status", "--json"]);
    let initial_digest = initial_status["workflow_digest"]
        .as_str()
        .expect("initial workflow_digest")
        .to_owned();

    // Add Task 1 and wait until it is actively inside turn 1.
    let t1 = run_cli_json(
        &state_dir,
        &[
            "task", "add", "--id", "p2-t1", "--title", "Task One", "--json",
        ],
    );
    let t1_id = t1["task"]["id"].as_str().unwrap().to_owned();
    wait_for_file(
        &control_dir.join("in-turn-1.marker"),
        Duration::from_secs(15),
    );

    // Reload 1: Editor-style atomic rename with INVALID YAML/template candidate.
    atomic_replace(
        &wf_path,
        "---\ntracker:\n  kind: [unclosed_yaml\n---\n{{ unclosed_liquid\n",
    );
    let after_invalid = wait_for_status(
        &state_dir,
        Duration::from_secs(10),
        "invalid reload error recorded",
        |v| {
            v["last_reload_error"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
        },
    );
    assert_eq!(
        after_invalid["workflow_digest"].as_str(),
        Some(initial_digest.as_str()),
        "invalid reload must preserve last valid workflow_digest"
    );

    // Reload 2: Editor-style atomic rename with PERMISSION-EXPANDING unauthorized candidate.
    let unauthorized_doc = build_workflow_doc(
        &worktrees_dir,
        "gated_write_ready",
        &control_dir,
        "gpt-unauthorized-model",
        30,
        2,
        1,
        &hooks_yaml,
        "UNAUTHORIZED_V2",
    );
    atomic_replace(&wf_path, &unauthorized_doc);
    let after_unauth = wait_for_status(
        &state_dir,
        Duration::from_secs(10),
        "permission-expanding unauthorized reload recorded",
        |v| {
            v["pending_reload_authorization"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
                && v["last_reload_error"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty())
        },
    );
    assert_eq!(
        after_unauth["workflow_digest"].as_str(),
        Some(initial_digest.as_str()),
        "unauthorized permission-expanding reload must preserve last valid workflow_digest"
    );

    // Reload 3: Editor-style atomic rename with VALID non-expanding candidate.
    let reloaded_doc = build_workflow_doc(
        &worktrees_dir,
        "gated_write_ready",
        &control_dir,
        "gpt-6.2-sol",
        15,
        2,
        1,
        &hooks_yaml,
        "RELOADED_PROMPT_V3",
    );
    atomic_replace(&wf_path, &reloaded_doc);
    let after_valid = wait_for_status(
        &state_dir,
        Duration::from_secs(10),
        "valid reload published and errors cleared",
        |v| {
            v["workflow_digest"]
                .as_str()
                .is_some_and(|d| d != initial_digest)
                && v["last_reload_error"].is_null()
                && v["pending_reload_authorization"].is_null()
        },
    );
    let reloaded_digest = after_valid["workflow_digest"]
        .as_str()
        .expect("reloaded workflow_digest")
        .to_owned();
    assert_ne!(reloaded_digest, initial_digest);

    // Release Task 1 so it completes on its pinned initial workflow_digest!
    fs::write(control_dir.join("release-1.marker"), "go\n").unwrap();
    let t1_review =
        wait_for_journal_state(&state_dir, &t1_id, "HumanReview", Duration::from_secs(20));
    assert_eq!(
        t1_review["journal"]["workflow_digest"].as_str(),
        Some(initial_digest.as_str()),
        "active Task 1 attempt must stay pinned to its initial authorized workflow_digest"
    );
    assert_eq!(t1_review["review"]["passed"], true);
    assert_eq!(t1_review["review"]["pinned_base_commit"], head_sha);
    let t1_wt = PathBuf::from(t1_review["journal"]["worktree_path"].as_str().unwrap());
    let t1_wt_canon = fs::canonicalize(&t1_wt).unwrap();
    let t1_evidence = PathBuf::from(t1_review["journal"]["evidence_path"].as_str().unwrap());
    assert!(t1_evidence.exists(), "Task 1 ReviewRecord must exist");

    // Verify initial hook order & environment for Task 1.
    let t1_hooks_first: Vec<Vec<String>> = fs::read_to_string(&hook_log)
        .unwrap()
        .lines()
        .map(|l| l.split('|').map(str::to_owned).collect())
        .filter(|parts: &Vec<String>| parts.get(1).map(String::as_str) == Some(t1_id.as_str()))
        .collect();
    assert_eq!(
        t1_hooks_first
            .iter()
            .map(|p| p[0].as_str())
            .collect::<Vec<_>>(),
        vec!["after_create", "before_run", "after_run"],
        "unexpected initial hook sequence for Task 1: {t1_hooks_first:?}"
    );
    for entry in &t1_hooks_first {
        assert_eq!(
            fs::canonicalize(&entry[2]).unwrap(),
            t1_wt_canon,
            "hook pwd must match validated worktree"
        );
        assert_eq!(
            fs::canonicalize(&entry[3]).unwrap(),
            t1_wt_canon,
            "SYMPHONY_WORKTREE_PATH must match validated worktree"
        );
        assert_eq!(
            entry[4], "symphony-worktree",
            "SYMPHONY_PROFILE must be symphony-worktree"
        );
    }

    // Trigger a second attempt on Task 1 via `task retry --changes` and verify `after_create` does NOT re-run,
    // while `before_run` and `after_run` run per attempt.
    let gen_before_retry = t1_review["journal"]["current_generation"].as_u64().unwrap();
    let _ = run_cli_json(
        &state_dir,
        &[
            "task",
            "retry",
            &t1_id,
            "--changes",
            "Second attempt hook check",
            "--json",
        ],
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut t1_after_retry = Value::Null;
    while Instant::now() < deadline {
        let v = run_cli_json(&state_dir, &["task", "show", &t1_id, "--json"]);
        if v["journal_state"] == "HumanReview"
            && v["journal"]["current_generation"].as_u64().unwrap_or(0) > gen_before_retry
        {
            t1_after_retry = v;
            break;
        }
        thread::sleep(Duration::from_millis(40));
    }
    assert_eq!(t1_after_retry["journal_state"], "HumanReview");
    let t1_hooks_second: Vec<String> = fs::read_to_string(&hook_log)
        .unwrap()
        .lines()
        .map(|l| l.split('|').map(str::to_owned).collect::<Vec<_>>())
        .filter(|parts| parts.get(1).map(String::as_str) == Some(t1_id.as_str()))
        .map(|parts| parts[0].clone())
        .collect();
    assert_eq!(
        t1_hooks_second,
        vec![
            "after_create",
            "before_run",
            "after_run",
            "before_run",
            "after_run"
        ],
        "after_create must run only on initial creation; before_run/after_run must run per attempt"
    );
    let t1_evidence_final =
        PathBuf::from(t1_after_retry["journal"]["evidence_path"].as_str().unwrap());
    assert!(t1_evidence_final.exists());

    // Add Task 2 (dispatched AFTER the valid reload) -> must run with the new workflow_digest and prompt!
    let t2 = run_cli_json(
        &state_dir,
        &[
            "task", "add", "--id", "p2-t2", "--title", "Task Two", "--json",
        ],
    );
    let t2_id = t2["task"]["id"].as_str().unwrap().to_owned();
    let t2_review =
        wait_for_journal_state(&state_dir, &t2_id, "HumanReview", Duration::from_secs(20));
    assert_eq!(
        t2_review["journal"]["workflow_digest"].as_str(),
        Some(reloaded_digest.as_str()),
        "Task 2 dispatched after valid reload must use the new workflow_digest"
    );
    assert_eq!(t2_review["review"]["passed"], true);
    let t2_wt = PathBuf::from(t2_review["journal"]["worktree_path"].as_str().unwrap());
    let t2_evidence = PathBuf::from(t2_review["journal"]["evidence_path"].as_str().unwrap());
    assert!(t2_evidence.exists());

    // Confirm Task 2 actually received the reloaded prompt body.
    let turns_raw = fs::read_to_string(control_dir.join("turns.jsonl")).unwrap();
    let last_turn: Value = serde_json::from_str(turns_raw.lines().last().unwrap()).unwrap();
    assert!(
        last_turn["input"]
            .as_str()
            .unwrap()
            .contains("RELOADED_PROMPT_V3"),
        "Task 2 prompt should contain reloaded prompt text: {last_turn}"
    );

    // Create a human-owned unowned directory in workspace_root.
    let human_scratch = worktrees_dir.join("human-scratch");
    fs::create_dir_all(&human_scratch).unwrap();
    fs::write(human_scratch.join("notes.txt"), "do not delete me\n").unwrap();

    // Stop service cleanly, mark both tasks Done offline, and dirty Task 2's worktree.
    svc.stop_cleanly();

    let t1_done = run_cli_json(&state_dir, &["task", "done", &t1_id, "--json"]);
    assert_eq!(t1_done["journal_state"], "Done");
    let t2_done = run_cli_json(&state_dir, &["task", "done", &t2_id, "--json"]);
    assert_eq!(t2_done["journal_state"], "Done");

    // Dirty Task 2's worktree after marking Done so startup cleanup must retain it!
    fs::write(
        t2_wt.join("dirty_after_done.txt"),
        "unreviewed manual edit\n",
    )
    .unwrap();
    assert!(
        t1_wt.exists(),
        "Task 1 worktree still on disk until restart cleanup"
    );
    assert!(t2_wt.exists());

    // Restart service -> startup cleanup reconciliation runs automatically!
    let mut svc2 = ServiceGuard::spawn(&repo, &state_dir, &wf_path);

    let status_after_restart = run_cli_json(&state_dir, &["status", "--json"]);
    let last_cleanup = &status_after_restart["last_cleanup"];
    assert!(
        !last_cleanup.is_null(),
        "last_cleanup should be populated after restart"
    );

    // Task 1: positively owned, reviewed, unchanged -> REMOVED, before_remove ran, evidence preserved!
    assert!(
        !t1_wt.exists(),
        "Task 1 reviewed unchanged worktree must be removed on restart cleanup"
    );
    assert!(
        t1_evidence_final.exists(),
        "Task 1 independent ReviewRecord must be preserved after worktree removal"
    );
    let t1_after_cleanup = run_cli_json(&state_dir, &["task", "show", &t1_id, "--json"]);
    assert_eq!(t1_after_cleanup["journal"]["cleanup_state"], "cleaned");
    assert_eq!(t1_after_cleanup["review"]["passed"], true);

    let hook_log_final = fs::read_to_string(&hook_log).unwrap();
    assert!(
        hook_log_final
            .lines()
            .any(|l| l.starts_with(&format!("before_remove|{t1_id}|"))),
        "before_remove must have run for Task 1: {hook_log_final}"
    );

    // Task 2: dirty worktree -> RETAINED with digest/dirty reason, evidence preserved!
    assert!(
        t2_wt.exists(),
        "Task 2 dirty worktree must be retained on restart cleanup"
    );
    assert!(
        t2_evidence.exists(),
        "Task 2 ReviewRecord must be preserved"
    );
    let t2_after_cleanup = run_cli_json(&state_dir, &["task", "show", &t2_id, "--json"]);
    assert_eq!(t2_after_cleanup["journal"]["cleanup_state"], "retained");
    let t2_reason = t2_after_cleanup["journal"]["cleanup_reason"]
        .as_str()
        .unwrap_or("")
        .to_lowercase();
    assert!(
        t2_reason.contains("dirty")
            || t2_reason.contains("digest")
            || t2_reason.contains("changed")
            || t2_reason.contains("mismatch"),
        "expected dirty/digest mismatch cleanup_reason for Task 2, got: {t2_reason}"
    );

    // Human-owned directory -> RETAINED and reported in status.last_cleanup.retained!
    assert!(
        human_scratch.exists(),
        "human-owned directory must be retained"
    );
    let retained = last_cleanup["retained"]
        .as_array()
        .expect("last_cleanup.retained array");
    assert!(
        retained.iter().any(|entry| {
            entry["path"]
                .as_str()
                .is_some_and(|p| p.ends_with("human-scratch"))
        }),
        "human-scratch must be reported in status.last_cleanup.retained: {retained:?}"
    );

    svc2.stop_cleanly();
}

#[test]
fn phase2_exit_check_hook_timeout_and_failure_semantics() {
    // Part A: `before_run` timeout aborts attempt cleanly via supervisor (process group killed,
    // `after_run` still runs best-effort, task enters RetryWait without launching Codex).
    {
        let tmp = short_tempdir();
        let (repo, _) = init_disposable_repo(tmp.path());
        let state_dir = tmp.path().join("state");
        let worktrees_dir = tmp.path().join("wt");
        let control_dir = tmp.path().join("ctl");
        fs::create_dir_all(&control_dir).unwrap();
        let after_run_marker = tmp.path().join("after_run_ran.txt");

        let hooks_yaml = format!(
            "hooks:\n  timeout_ms: 400\n  before_run: \"sleep 10\"\n  after_run: \"echo after_run_ok >> {}\"\n",
            after_run_marker.display()
        );
        let wf_path = repo.join("WORKFLOW.md");
        fs::write(
            &wf_path,
            build_workflow_doc(
                &worktrees_dir,
                "write_ready",
                &control_dir,
                "gpt-6.2-sol",
                30,
                1,
                10,
                &hooks_yaml,
                "TIMEOUT_TEST",
            ),
        )
        .unwrap();

        let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);
        let t = run_cli_json(
            &state_dir,
            &[
                "task",
                "add",
                "--id",
                "p2-timeout",
                "--title",
                "Before run timeout",
                "--json",
            ],
        );
        let tid = t["task"]["id"].as_str().unwrap().to_owned();

        let retry_wait =
            wait_for_journal_state(&state_dir, &tid, "RetryWait", Duration::from_secs(15));
        assert_eq!(retry_wait["journal"]["failure_count"], 1);
        let reason = retry_wait["journal"]["retry_reason"]
            .as_str()
            .unwrap_or("")
            .to_lowercase();
        assert!(
            reason.contains("before_run") && reason.contains("timed out"),
            "expected before_run timeout retry_reason, got: {reason}"
        );
        assert_eq!(
            read_counter(&control_dir, "session"),
            0,
            "Codex must NOT be launched when before_run times out"
        );
        assert!(
            after_run_marker.exists(),
            "after_run must still run best-effort after before_run timeout"
        );

        svc.stop_cleanly();
    }

    // Part B: `after_run` failure (`exit 1`) is logged and ignored (task still reaches HumanReview),
    // and `before_remove` failure (`exit 1`) is logged and ignored (cleanup still removes worktree
    // and preserves evidence).
    {
        let tmp = short_tempdir();
        let (repo, _) = init_disposable_repo(tmp.path());
        let state_dir = tmp.path().join("state");
        let worktrees_dir = tmp.path().join("wt");
        let control_dir = tmp.path().join("ctl");
        fs::create_dir_all(&control_dir).unwrap();
        let after_run_marker = tmp.path().join("after_run_failed.marker");
        let before_remove_marker = tmp.path().join("before_remove_failed.marker");

        let hooks_yaml = format!(
            "hooks:\n  timeout_ms: 5000\n  after_run: \"echo failed >> {}; exit 1\"\n  before_remove: \"echo failed >> {}; exit 1\"\n",
            after_run_marker.display(),
            before_remove_marker.display(),
        );
        let wf_path = repo.join("WORKFLOW.md");
        fs::write(
            &wf_path,
            build_workflow_doc(
                &worktrees_dir,
                "write_ready",
                &control_dir,
                "gpt-6.2-sol",
                30,
                1,
                1,
                &hooks_yaml,
                "NON_FATAL_HOOK_FAILURES",
            ),
        )
        .unwrap();

        let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);
        let t = run_cli_json(
            &state_dir,
            &[
                "task",
                "add",
                "--id",
                "p2-nonfatal",
                "--title",
                "Non-fatal hook failures",
                "--json",
            ],
        );
        let tid = t["task"]["id"].as_str().unwrap().to_owned();

        let review =
            wait_for_journal_state(&state_dir, &tid, "HumanReview", Duration::from_secs(20));
        assert!(after_run_marker.exists(), "after_run must have executed");
        assert_eq!(review["review"]["passed"], true);
        let wt_path = PathBuf::from(review["journal"]["worktree_path"].as_str().unwrap());
        let evidence_path = PathBuf::from(review["journal"]["evidence_path"].as_str().unwrap());
        assert!(evidence_path.exists());

        let logs = run_cli_json(&state_dir, &["logs", &tid, "--json"]);
        let events = logs["events"].as_array().expect("logs events array");
        assert!(
            events.iter().any(|e| {
                e["event_kind"] == "hook_failed"
                    && e["message"]
                        .as_str()
                        .is_some_and(|m| m.contains("after_run"))
            }),
            "after_run failure must be logged in journal events: {events:?}"
        );

        // Stop service, mark Done offline, restart -> before_remove exits 1 but cleanup still removes worktree!
        svc.stop_cleanly();
        let done = run_cli_json(&state_dir, &["task", "done", &tid, "--json"]);
        assert_eq!(done["journal_state"], "Done");

        let mut svc2 = ServiceGuard::spawn(&repo, &state_dir, &wf_path);
        assert!(
            before_remove_marker.exists(),
            "before_remove must have executed"
        );
        assert!(
            !wt_path.exists(),
            "before_remove failure must be logged and ignored; worktree must still be removed"
        );
        assert!(
            evidence_path.exists(),
            "independent ReviewRecord must be preserved after cleanup"
        );

        let show_after_cleanup = run_cli_json(&state_dir, &["task", "show", &tid, "--json"]);
        assert_eq!(show_after_cleanup["journal"]["cleanup_state"], "cleaned");
        assert!(
            show_after_cleanup["journal"]["cleanup_reason"]
                .as_str()
                .is_some_and(|r| r.contains("before_remove")),
            "cleanup_reason should record ignored before_remove warning: {}",
            show_after_cleanup["journal"]
        );
        assert_eq!(show_after_cleanup["review"]["passed"], true);

        let logs_after_cleanup = run_cli_json(&state_dir, &["logs", &tid, "--json"]);
        let events_after = logs_after_cleanup["events"]
            .as_array()
            .expect("logs events array");
        assert!(
            events_after.iter().any(|e| {
                e["event_kind"] == "hook_failed"
                    && e["message"]
                        .as_str()
                        .is_some_and(|m| m.contains("before_remove"))
            }),
            "before_remove failure must be logged in journal events: {events_after:?}"
        );

        svc2.stop_cleanly();
    }
}

#[test]
fn phase2_exit_check_interrupted_hook_and_interrupted_cleanup_recovery() {
    // Part A: Interrupt a running `before_run` hook via SIGKILL; repeated restarts must fence
    // the task, never silently replay the hook, spawn no duplicate worker, and preserve the worktree.
    {
        let tmp = short_tempdir();
        let (repo, _) = init_disposable_repo(tmp.path());
        let state_dir = tmp.path().join("state");
        let worktrees_dir = tmp.path().join("wt");
        let control_dir = tmp.path().join("ctl");
        fs::create_dir_all(&control_dir).unwrap();
        let hook_marker = tmp.path().join("before_run_started.log");

        let hooks_yaml = format!(
            "hooks:\n  timeout_ms: 30000\n  before_run: |\n    echo before_run_started >> {}\n    sleep 30\n",
            hook_marker.display()
        );
        let wf_path = repo.join("WORKFLOW.md");
        fs::write(
            &wf_path,
            build_workflow_doc(
                &worktrees_dir,
                "write_ready",
                &control_dir,
                "gpt-6.2-sol",
                30,
                2,
                1,
                &hooks_yaml,
                "INTERRUPT_HOOK_TEST",
            ),
        )
        .unwrap();

        let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);
        let t = run_cli_json(
            &state_dir,
            &[
                "task",
                "add",
                "--id",
                "p2-inthook",
                "--title",
                "Interrupted hook",
                "--json",
            ],
        );
        let tid = t["task"]["id"].as_str().unwrap().to_owned();

        // Wait until `before_run` is actively executing (active_hook is already durably recorded).
        wait_for_file(&hook_marker, Duration::from_secs(15));

        // Abruptly SIGKILL the service process!
        svc.kill_abruptly();

        // Allow the supervisor's stdin-EOF teardown to reap the hook process group and release lock.
        thread::sleep(Duration::from_millis(500));

        let mut expected_gen: Option<u64> = None;
        let mut preserved_wt: Option<PathBuf> = None;

        // Restart TWICE (repeated reconciliation) and assert invariants after each restart.
        for restart_num in 1..=2 {
            let mut restarted = ServiceGuard::spawn(&repo, &state_dir, &wf_path);

            let show = run_cli_json(&state_dir, &["task", "show", &tid, "--json"]);
            assert_eq!(
                show["journal_state"], "Blocked",
                "restart {restart_num}: interrupted hook task must be fenced as Blocked"
            );
            assert_eq!(
                show["journal"]["fenced"], true,
                "restart {restart_num}: fenced must be true"
            );
            assert_eq!(
                show["journal"]["interrupted_hook"], "before_run",
                "restart {restart_num}: interrupted_hook must be before_run"
            );

            let gen_now = show["journal"]["current_generation"].as_u64().unwrap();
            match expected_gen {
                None => expected_gen = Some(gen_now),
                Some(prev) => assert_eq!(
                    gen_now, prev,
                    "restart {restart_num}: current_generation must not increment on repeated reconciliation"
                ),
            }

            let wt = PathBuf::from(show["journal"]["worktree_path"].as_str().unwrap());
            assert!(
                wt.exists(),
                "restart {restart_num}: worktree must be preserved on disk"
            );
            preserved_wt = Some(wt);

            let status = run_cli_json(&state_dir, &["status", "--json"]);
            assert!(
                status["active_workers"].as_array().unwrap().is_empty(),
                "restart {restart_num}: no duplicate worker may be spawned"
            );

            let marker_lines = fs::read_to_string(&hook_marker).unwrap().lines().count();
            assert_eq!(
                marker_lines, 1,
                "restart {restart_num}: interrupted before_run hook must NOT be silently replayed"
            );
            assert_eq!(
                read_counter(&control_dir, "session"),
                0,
                "restart {restart_num}: Codex must not have been launched"
            );

            restarted.stop_cleanly();
        }
        assert!(preserved_wt.unwrap().exists());
    }

    // Part B: Interrupt cleanup separately via SIGKILL during startup cleanup; repeated restarts
    // must record `cleanup_state == "interrupted"`, preserve the uncertain worktree on disk,
    // spawn no duplicate worker, and keep the independent ReviewRecord intact.
    {
        let tmp = short_tempdir();
        let (repo, _) = init_disposable_repo(tmp.path());
        let state_dir = tmp.path().join("state");
        let worktrees_dir = tmp.path().join("wt");
        let control_dir = tmp.path().join("ctl");
        fs::create_dir_all(&control_dir).unwrap();
        let cleanup_marker = tmp.path().join("cleanup_before_remove.marker");

        let hooks_yaml = format!(
            "hooks:\n  timeout_ms: 5000\n  before_remove: \"echo started >> {}\"\n",
            cleanup_marker.display()
        );
        let wf_path = repo.join("WORKFLOW.md");
        fs::write(
            &wf_path,
            build_workflow_doc(
                &worktrees_dir,
                "write_ready",
                &control_dir,
                "gpt-6.2-sol",
                30,
                2,
                1,
                &hooks_yaml,
                "INTERRUPT_CLEANUP_TEST",
            ),
        )
        .unwrap();

        let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);
        let t = run_cli_json(
            &state_dir,
            &[
                "task",
                "add",
                "--id",
                "p2-intcleanup",
                "--title",
                "Interrupted cleanup",
                "--json",
            ],
        );
        let tid = t["task"]["id"].as_str().unwrap().to_owned();

        let review =
            wait_for_journal_state(&state_dir, &tid, "HumanReview", Duration::from_secs(20));
        assert_eq!(review["review"]["passed"], true);
        let wt_path = PathBuf::from(review["journal"]["worktree_path"].as_str().unwrap());
        let evidence_path = PathBuf::from(review["journal"]["evidence_path"].as_str().unwrap());
        let gen_before = review["journal"]["current_generation"].as_u64().unwrap();
        assert!(wt_path.exists());
        assert!(evidence_path.exists());

        // Stop cleanly and mark Done offline so cleanup runs on next startup.
        svc.stop_cleanly();
        let done = run_cli_json(&state_dir, &["task", "done", &tid, "--json"]);
        assert_eq!(done["journal_state"], "Done");

        // Start service with deterministic pause before `git worktree remove`.
        // Do NOT wait_ready because startup cleanup runs before the control loop accepts RPCs.
        let mut paused_svc = ServiceGuard::spawn_with_env(
            &repo,
            &state_dir,
            &wf_path,
            &[("SYMPHONY_CLEANUP_PAUSE_BEFORE_REMOVE_MS", "15000")],
            false,
        );
        wait_for_file(&cleanup_marker, Duration::from_secs(15));
        // Give cleanup a brief moment to record `removing` and enter the 15s pause.
        thread::sleep(Duration::from_millis(150));

        // Abruptly SIGKILL during cleanup!
        paused_svc.kill_abruptly();
        thread::sleep(Duration::from_millis(250));

        // Restart TWICE WITHOUT the pause env var (repeated reconciliation).
        for restart_num in 1..=2 {
            let mut restarted = ServiceGuard::spawn(&repo, &state_dir, &wf_path);

            let show = run_cli_json(&state_dir, &["task", "show", &tid, "--json"]);
            assert_eq!(
                show["journal"]["cleanup_state"], "interrupted",
                "restart {restart_num}: cleanup_state must be recorded as interrupted"
            );
            assert!(
                show["journal"]["cleanup_reason"]
                    .as_str()
                    .is_some_and(|r| !r.is_empty()),
                "restart {restart_num}: cleanup_reason must be non-empty"
            );
            assert_eq!(
                show["journal"]["current_generation"].as_u64().unwrap(),
                gen_before,
                "restart {restart_num}: no new worker generation may be launched"
            );
            assert!(
                wt_path.exists(),
                "restart {restart_num}: repeated reconciliation must preserve uncertain worktree on disk"
            );
            assert!(
                evidence_path.exists(),
                "restart {restart_num}: independent ReviewRecord must remain intact on disk"
            );
            assert_eq!(
                show["review"]["passed"], true,
                "restart {restart_num}: ReviewRecord must remain readable via task show"
            );

            let status = run_cli_json(&state_dir, &["status", "--json"]);
            assert!(
                status["active_workers"].as_array().unwrap().is_empty(),
                "restart {restart_num}: no duplicate worker may be running"
            );

            restarted.stop_cleanly();
        }
    }
}
