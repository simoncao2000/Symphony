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
    tempfile::Builder::new()
        .prefix("sp-")
        .tempdir_in("/tmp")
        .expect("tempdir")
}

struct ServiceGuard {
    state_dir: PathBuf,
    child: Option<Child>,
}

impl ServiceGuard {
    fn spawn(repo: &Path, state_dir: &Path, workflow: &Path) -> Self {
        let child = Command::new(symphony_bin())
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .current_dir(repo)
            .arg("--state-dir")
            .arg(state_dir)
            .args(["start", "--workflow", workflow.to_str().unwrap()])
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

    fn stop_cleanly(&mut self) {
        let out = run_cli(&self.state_dir, &["stop", "--json"]);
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

fn run_cli_in_dir(cwd: &Path, state_dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
        .current_dir(cwd)
        .arg("--state-dir")
        .arg(state_dir)
        .args(args)
        .output()
        .expect("run symphony cli in dir")
}

fn run_cli_json(cwd: &Path, state_dir: &Path, args: &[&str]) -> Value {
    let out = run_cli_in_dir(cwd, state_dir, args);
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
    panic!("task `{task_ref}` did not reach `{expected}` within {timeout:?}; last={last}");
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

fn init_repo(root: &Path) -> PathBuf {
    let repo = root.join("repo");
    fs::create_dir_all(&repo).unwrap();
    git_cmd(&repo, &["init", "-q", "-b", "main"]);
    fs::write(repo.join("README.md"), "# Repo\n").unwrap();
    git_cmd(&repo, &["add", "README.md"]);
    git_cmd(&repo, &["commit", "-q", "-m", "initial commit"]);
    repo
}

fn write_workflow(
    repo: &Path,
    workspace_root: &Path,
    control_dir: &Path,
    scenario: &str,
    concurrency: u32,
    prompt: &str,
) -> PathBuf {
    let python = fs::canonicalize("/usr/bin/python3").expect("python3");
    let wf = repo.join("WORKFLOW.md");
    let content = format!(
        r#"---
tracker:
  kind: local
  required_labels: []
workspace:
  root: {}
  base_ref: refs/heads/main
polling:
  interval_seconds: 1
agent:
  max_concurrent_agents: {}
  max_concurrent_agents_by_state:
    Open: {}
  max_turns: 20
  max_task_turns: 20
  max_failure_retries: 1
  retry_base_backoff_seconds: 5
  retry_max_backoff_seconds: 10
  inactivity_timeout_seconds: 60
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
    - - /usr/bin/true
  timeout_seconds: 30
---
{prompt}"#,
        workspace_root.display(),
        concurrency,
        concurrency,
        python.display(),
        SCRIPTED_SERVER,
        scenario,
        control_dir.display(),
        python.display(),
    );
    fs::write(&wf, content).expect("write workflow");
    wf
}

const DEPENDENCY_PROMPT: &str = "Task {{ issue.identifier }}: {{ issue.title }}
{% if dependencies.size > 0 %}Deps:
{% for dependency in dependencies %}- {{ dependency.identifier }}: {{ dependency.handoff }}
{% endfor %}{% endif %}
";

#[test]
fn run_plans_parallel_dag_with_handoffs_and_one_human_review() {
    let tmp = short_tempdir();
    let repo = init_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let control_dir = tmp.path().join("ctl");
    let wf = write_workflow(
        &repo,
        &tmp.path().join("wt"),
        &control_dir,
        "plan_steps",
        2,
        DEPENDENCY_PROMPT,
    );
    let idea = "Build a small feature with two independent parts and one final integration check that reads both parts, verifies that each part landed in the shared base, and reports the combined result for the operator to review.";

    let created = run_cli_json(&repo, &state_dir, &["run", idea, "--json"]);
    let subtasks = created["subtasks"].as_array().expect("subtasks");
    assert_eq!(subtasks.len(), 3, "plan must create three steps: {created}");
    let step0_desc = subtasks[0]["task"]["description"]
        .as_str()
        .expect("step 0 description");
    assert!(
        step0_desc.contains("Do only this step; other steps run separately."),
        "step 0 must carry scope instruction: {step0_desc}"
    );
    let this_step_pos = step0_desc
        .find("This step:")
        .expect("step 0 must include 'This step:'");
    let context_pos = step0_desc
        .find("Plan context (background only; do not implement other steps):")
        .expect("step 0 must include labeled Plan context");
    assert!(
        this_step_pos < context_pos,
        "step instructions must come before plan background context: {step0_desc}"
    );
    assert_eq!(subtasks[0]["task"]["chain"]["index"], 1);
    assert_eq!(subtasks[2]["task"]["chain"]["count"], 3);
    assert_eq!(
        subtasks[2]["task"]["dependencies"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let ids: Vec<String> = subtasks
        .iter()
        .map(|item| item["task"]["id"].as_str().unwrap().to_owned())
        .collect();

    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf);
    let final_show =
        wait_for_journal_state(&state_dir, &ids[2], "HumanReview", Duration::from_secs(90));

    // Intermediate steps are auto-accepted; only the last step waits for a human.
    for id in &ids[..2] {
        let shown = wait_for_journal_state(&state_dir, id, "Done", Duration::from_secs(30));
        assert_eq!(shown["review"]["passed"], true);
    }
    assert_eq!(final_show["review"]["passed"], true);

    let verify_result = fs::read_to_string(control_dir.join("verify_result.txt"))
        .expect("verify step must inspect its merged base");
    assert_eq!(verify_result.trim(), "ok");
    let verify_prompt =
        fs::read_to_string(control_dir.join("verify_prompt.txt")).expect("verify prompt recorded");
    assert!(
        verify_prompt.contains("handoff from write a"),
        "prompt must include first handoff: {verify_prompt}"
    );
    assert!(
        verify_prompt.contains("handoff from write b"),
        "prompt must include second handoff: {verify_prompt}"
    );

    // `task show` exposes plan step state and the durable handoff.
    let shown = run_cli(&state_dir, &["task", "show", &ids[0]]);
    let text = String::from_utf8_lossy(&shown.stdout);
    assert!(text.contains("plan_step: 1/3"), "stdout: {text}");
    assert!(
        text.contains("handoff: handoff from write a"),
        "stdout: {text}"
    );

    // A restart keeps the handoff durable: it is read back from evidence on disk.
    svc.stop_cleanly();
    let shown = run_cli(&state_dir, &["task", "show", &ids[2]]);
    let text = String::from_utf8_lossy(&shown.stdout);
    assert!(text.contains("plan_step: 3/3"), "stdout: {text}");
    assert!(
        text.contains("handoff: verified both handoffs"),
        "stdout: {text}"
    );
}

#[test]
fn short_idea_and_no_plan_skip_the_planner() {
    let tmp = short_tempdir();
    let repo = init_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let control_dir = tmp.path().join("ctl");
    write_workflow(
        &repo,
        &tmp.path().join("wt"),
        &control_dir,
        "plan_steps",
        2,
        DEPENDENCY_PROMPT,
    );

    let created = run_cli_json(&repo, &state_dir, &["run", "Add a logout button", "--json"]);
    assert!(
        created["subtasks"].is_null(),
        "short idea stays single: {created}"
    );
    assert_eq!(created["task"]["title"], "Add a logout button");
    assert!(
        !control_dir.join("turns.jsonl").exists(),
        "short idea must not call the planner"
    );

    let idea = "Build a small feature with two independent parts and one final integration check that reads both parts, verifies that each part landed in the shared base, and reports the combined result for the operator to review.";
    let created = run_cli_json(&repo, &state_dir, &["run", idea, "--no-plan", "--json"]);
    assert!(
        created["subtasks"].is_null(),
        "--no-plan stays single: {created}"
    );
    assert!(
        !control_dir.join("turns.jsonl").exists(),
        "--no-plan must not call the planner"
    );
}

#[test]
fn invalid_planner_output_falls_back_to_one_task() {
    let tmp = short_tempdir();
    let repo = init_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let control_dir = tmp.path().join("ctl");
    write_workflow(
        &repo,
        &tmp.path().join("wt"),
        &control_dir,
        "plan_invalid",
        2,
        DEPENDENCY_PROMPT,
    );
    let idea = "Build a small feature with two independent parts and one final integration check that reads both parts, verifies that each part landed in the shared base, and reports the combined result for the operator to review.";

    let created = run_cli_json(&repo, &state_dir, &["run", idea, "--json"]);
    assert!(
        created["subtasks"].is_null(),
        "fallback creates one task: {created}"
    );
    assert!(created["task"]["chain"].is_null());
    let turns = fs::read_to_string(control_dir.join("turns.jsonl")).expect("planner was called");
    assert_eq!(
        turns.lines().count(),
        1,
        "planner makes one bounded call: {turns}"
    );
}

#[test]
fn split_flag_is_a_deprecated_alias_for_default_planning() {
    let tmp = short_tempdir();
    let repo = init_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let control_dir = tmp.path().join("ctl");
    write_workflow(
        &repo,
        &tmp.path().join("wt"),
        &control_dir,
        "plan_steps",
        2,
        DEPENDENCY_PROMPT,
    );

    let out = run_cli_in_dir(
        &repo,
        &state_dir,
        &["run", "Add a logout button", "--split", "--json"],
    );
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        stderr.matches("`--split` is deprecated").count(),
        1,
        "stderr={stderr}"
    );
    // The alias forces planning even for a short idea.
    let created: Value = serde_json::from_slice(&out.stdout).expect("json");
    assert_eq!(
        created["subtasks"].as_array().map(Vec::len),
        Some(3),
        "{created}"
    );
    let turns = fs::read_to_string(control_dir.join("turns.jsonl")).expect("planner was called");
    assert_eq!(turns.lines().count(), 1);
}

fn task_count(repo: &Path, state_dir: &Path) -> usize {
    let list = run_cli_json(repo, state_dir, &["task", "list", "--json"]);
    list["tasks"].as_array().expect("tasks").len()
}

fn planner_calls(control_dir: &Path) -> usize {
    fs::read_to_string(control_dir.join("turns.jsonl")).map_or(0, |t| t.lines().count())
}

const LONG_IDEA: &str = "Build a small feature with two independent parts and one final integration check that reads both parts, verifies that each part landed in the shared base, and reports the combined result for the operator to review.";

#[test]
fn keyed_fallback_then_replay_creates_no_duplicates_and_skips_the_planner() {
    let tmp = short_tempdir();
    let repo = init_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let control_dir = tmp.path().join("ctl");
    let wt = tmp.path().join("wt");
    write_workflow(
        &repo,
        &wt,
        &control_dir,
        "plan_invalid",
        2,
        DEPENDENCY_PROMPT,
    );

    let first = run_cli_json(
        &repo,
        &state_dir,
        &["run", LONG_IDEA, "--id", "K", "--json"],
    );
    assert!(first["subtasks"].is_null(), "fallback is one task: {first}");
    assert_eq!(planner_calls(&control_dir), 1);

    // The planner would now succeed, but the key already belongs to the fallback task.
    write_workflow(&repo, &wt, &control_dir, "plan_steps", 2, DEPENDENCY_PROMPT);
    let replay = run_cli_json(
        &repo,
        &state_dir,
        &["run", LONG_IDEA, "--id", "K", "--json"],
    );
    assert!(
        replay["subtasks"].is_null(),
        "replay stays single: {replay}"
    );
    assert_eq!(replay["replayed"], true, "{replay}");
    assert_eq!(replay["task"]["id"], first["task"]["id"]);
    assert_eq!(
        planner_calls(&control_dir),
        1,
        "replay must not call the planner"
    );
    assert_eq!(task_count(&repo, &state_dir), 1, "no K-1..K-n next to K");
}

#[test]
fn keyed_planned_run_replays_without_a_planner_call() {
    let tmp = short_tempdir();
    let repo = init_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let control_dir = tmp.path().join("ctl");
    let wf = write_workflow(
        &repo,
        &tmp.path().join("wt"),
        &control_dir,
        "plan_steps",
        2,
        DEPENDENCY_PROMPT,
    );

    let first = run_cli_json(
        &repo,
        &state_dir,
        &["run", LONG_IDEA, "--id", "P", "--json"],
    );
    let ids: Vec<Value> = first["subtasks"]
        .as_array()
        .expect("planned subtasks")
        .iter()
        .map(|s| s["id"].clone())
        .collect();
    assert_eq!(ids.len(), 3, "{first}");
    assert_eq!(planner_calls(&control_dir), 1);

    let replay = run_cli_json(
        &repo,
        &state_dir,
        &["run", LONG_IDEA, "--id", "P", "--json"],
    );
    let replay_items = replay["subtasks"].as_array().expect("replayed subtasks");
    assert_eq!(
        replay_items
            .iter()
            .map(|s| s["id"].clone())
            .collect::<Vec<_>>(),
        ids
    );
    assert!(
        replay_items.iter().all(|s| s["replayed"] == true),
        "{replay}"
    );
    assert_eq!(
        planner_calls(&control_dir),
        1,
        "replay must not call the planner"
    );
    assert_eq!(task_count(&repo, &state_dir), 3);

    // An edited idea or changed run-level option under the same key is a conflict, not a silent replay.
    let edited = format!("{LONG_IDEA} Also add docs.");
    let out = run_cli_in_dir(&repo, &state_dir, &["run", &edited, "--id", "P", "--json"]);
    assert!(!out.status.success(), "edited idea must conflict");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("idempotency_conflict"), "stderr={stderr}");
    assert_eq!(planner_calls(&control_dir), 1);
    assert_eq!(task_count(&repo, &state_dir), 3);

    for conflicting_args in [
        vec!["run", LONG_IDEA, "--id", "P", "--priority", "1", "--json"],
        vec!["run", LONG_IDEA, "--id", "P", "--label", "extra", "--json"],
        vec!["run", LONG_IDEA, "--id", "P", "--dep", "SYM-999", "--json"],
        vec![
            "run",
            LONG_IDEA,
            "--id",
            "P",
            "--mode",
            "supervised",
            "--json",
        ],
        vec![
            "run",
            LONG_IDEA,
            "--id",
            "P",
            "--provider",
            "claude",
            "--json",
        ],
        vec![
            "run",
            LONG_IDEA,
            "--id",
            "P",
            "--category",
            "docs",
            "--json",
        ],
        vec!["run", LONG_IDEA, "--id", "P", "--review", "--json"],
        vec!["run", LONG_IDEA, "--id", "P", "--no-plan", "--json"],
    ] {
        let out = run_cli_in_dir(&repo, &state_dir, &conflicting_args);
        assert!(
            !out.status.success(),
            "replay with changed flags {conflicting_args:?} must conflict"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("idempotency_conflict"),
            "{conflicting_args:?} stderr={stderr}"
        );
        assert_eq!(planner_calls(&control_dir), 1);
        assert_eq!(task_count(&repo, &state_dir), 3);
    }

    // The same replay through the running service's IPC lookup.
    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf);
    let online = run_cli_json(
        &repo,
        &state_dir,
        &["run", LONG_IDEA, "--id", "P", "--json"],
    );
    assert_eq!(online["service_running"], true, "{online}");
    assert_eq!(
        online["subtasks"]
            .as_array()
            .expect("replayed subtasks")
            .iter()
            .map(|s| s["id"].clone())
            .collect::<Vec<_>>(),
        ids
    );
    assert!(
        online["subtasks"]
            .as_array()
            .unwrap()
            .iter()
            .all(|s| s["replayed"] == true),
        "{online}"
    );
    svc.stop_cleanly();
    // Workers may have run turns by now, so only the task count is checked here.
    assert_eq!(task_count(&repo, &state_dir), 3);
}

#[test]
fn split_conflicts_with_no_split() {
    let tmp = short_tempdir();
    let state_dir = tmp.path().join("state");
    let out = run_cli(&state_dir, &["run", "idea", "--split", "--no-split"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("cannot be used with"), "stderr={stderr}");
}

fn pid_alive(pid: &str) -> bool {
    Command::new("/bin/kill")
        .args(["-0", pid])
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn wait_for_file(path: &Path, timeout: Duration) -> String {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(text) = fs::read_to_string(path)
            && !text.trim().is_empty()
        {
            return text.trim().to_owned();
        }
        thread::sleep(Duration::from_millis(40));
    }
    panic!("{} did not appear within {timeout:?}", path.display());
}

#[test]
fn cancel_during_parallel_run_stops_every_child() {
    let tmp = short_tempdir();
    let repo = init_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let control_dir = tmp.path().join("ctl");
    let wf = write_workflow(
        &repo,
        &tmp.path().join("wt"),
        &control_dir,
        "plan_stall",
        2,
        DEPENDENCY_PROMPT,
    );
    let created = run_cli_json(
        &repo,
        &state_dir,
        &["run", "Stall two parallel steps", "--split", "--json"],
    );
    let ids: Vec<String> = created["subtasks"]
        .as_array()
        .expect("subtasks")
        .iter()
        .map(|item| item["task"]["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids.len(), 3);

    let _svc = ServiceGuard::spawn(&repo, &state_dir, &wf);
    // Both independent steps run at the same time under a cap of 2.
    let pid_a = wait_for_file(&control_dir.join("pid-a.txt"), Duration::from_secs(30));
    let pid_b = wait_for_file(&control_dir.join("pid-b.txt"), Duration::from_secs(30));
    assert!(pid_alive(&pid_a) && pid_alive(&pid_b));

    for id in &ids[..2] {
        let out = run_cli(&state_dir, &["task", "cancel", id, "--json"]);
        assert!(
            out.status.success(),
            "cancel {id}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    for id in &ids[..2] {
        wait_for_journal_state(&state_dir, id, "Canceled", Duration::from_secs(30));
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && (pid_alive(&pid_a) || pid_alive(&pid_b)) {
        thread::sleep(Duration::from_millis(40));
    }
    assert!(!pid_alive(&pid_a), "provider child a outlived cancel");
    assert!(!pid_alive(&pid_b), "provider child b outlived cancel");

    // The dependent step never starts after its dependencies are canceled.
    thread::sleep(Duration::from_secs(2));
    assert!(!control_dir.join("join_started.marker").exists());
    let shown = run_cli(&state_dir, &["task", "show", &ids[2], "--json"]);
    let shown: Value = serde_json::from_slice(&shown.stdout).expect("show json");
    assert_ne!(shown["journal_state"], "Running", "{shown}");
}

#[test]
fn keyed_short_split_replays_without_flag_and_missing_workflow_falls_back() {
    let tmp = short_tempdir();
    let repo = init_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let control_dir = tmp.path().join("ctl");
    write_workflow(
        &repo,
        &tmp.path().join("wt"),
        &control_dir,
        "plan_steps",
        2,
        DEPENDENCY_PROMPT,
    );

    // Keyed short `--split` plan, then replay WITHOUT `--split`: must replay the plan, not insert a duplicate.
    let first = run_cli_json(
        &repo,
        &state_dir,
        &["run", "Short idea", "--split", "--id", "S", "--json"],
    );
    assert_eq!(
        first["subtasks"].as_array().map(Vec::len),
        Some(3),
        "{first}"
    );
    assert_eq!(planner_calls(&control_dir), 1);

    let replay = run_cli_json(
        &repo,
        &state_dir,
        &["run", "Short idea", "--id", "S", "--json"],
    );
    assert_eq!(
        replay["subtasks"].as_array().map(Vec::len),
        Some(3),
        "{replay}"
    );
    assert!(
        replay["subtasks"]
            .as_array()
            .unwrap()
            .iter()
            .all(|s| s["replayed"] == true),
        "{replay}"
    );
    assert_eq!(planner_calls(&control_dir), 1);
    assert_eq!(task_count(&repo, &state_dir), 3);

    // Missing WORKFLOW.md falls back cleanly to a single task instead of aborting.
    let no_wf_repo = tmp.path().join("no-wf-repo");
    fs::create_dir_all(&no_wf_repo).unwrap();
    git_cmd(&no_wf_repo, &["init", "-q", "-b", "main"]);
    let no_wf_state = tmp.path().join("no-wf-state");
    let fallback = run_cli_json(&no_wf_repo, &no_wf_state, &["run", LONG_IDEA, "--json"]);
    assert!(fallback["subtasks"].is_null(), "{fallback}");
    assert_eq!(task_count(&no_wf_repo, &no_wf_state), 1);

    // Jira WORKFLOW.md rejects `run` before launching the planner.
    let jira_repo = tmp.path().join("jira-repo");
    fs::create_dir_all(&jira_repo).unwrap();
    git_cmd(&jira_repo, &["init", "-q", "-b", "main"]);
    fs::write(jira_repo.join("README.md"), "# Jira\n").unwrap();
    git_cmd(&jira_repo, &["add", "README.md"]);
    git_cmd(&jira_repo, &["commit", "-q", "-m", "initial commit"]);
    let jira_state = tmp.path().join("jira-state");
    let jira_ctl = tmp.path().join("jira-ctl");
    let jira_wf = write_workflow(
        &jira_repo,
        &tmp.path().join("jira-wt"),
        &jira_ctl,
        "plan_steps",
        1,
        DEPENDENCY_PROMPT,
    );
    let wf_text = fs::read_to_string(&jira_wf).unwrap();
    let jira_text = wf_text.replace(
        "  kind: local\n  required_labels: []\n",
        "  kind: jira\n  required_labels: [symphony]\n  base_url: https://example.atlassian.net\n  project: ENG\n  email_env: TEST_JIRA_EMAIL\n  api_token_env: TEST_JIRA_TOKEN\n",
    );
    assert_ne!(jira_text, wf_text);
    fs::write(&jira_wf, jira_text).unwrap();
    let jira_out = run_cli_in_dir(&jira_repo, &jira_state, &["run", LONG_IDEA, "--json"]);
    assert!(!jira_out.status.success(), "jira must reject run");
    let stderr = String::from_utf8_lossy(&jira_out.stderr);
    assert!(
        stderr.contains("Jira tracker is read-only"),
        "stderr={stderr}"
    );
    assert!(!jira_ctl.join("turns.jsonl").exists());
}

#[test]
fn long_state_dir_exceeding_unix_socket_limit_errors_actionably() {
    let tmp = short_tempdir();
    let repo = init_repo(tmp.path());
    let long_dir = tmp.path().join("a".repeat(110)).join("state");
    fs::create_dir_all(&long_dir).expect("create long state dir");
    let long_dir_str = long_dir.to_str().expect("utf8 path");

    let status_out = run_cli_in_dir(&repo, &long_dir, &["status", "--json"]);
    assert!(
        !status_out.status.success(),
        "status with oversized socket path must fail: stdout={}",
        String::from_utf8_lossy(&status_out.stdout)
    );
    let status_err = String::from_utf8_lossy(&status_out.stderr);
    assert!(
        status_err.contains("OS Unix socket path limit") && status_err.contains("--state-dir"),
        "expected actionable socket limit error, got: {status_err} (long_dir={long_dir_str})"
    );

    let wf = write_workflow(
        &repo,
        &tmp.path().join("wt"),
        &tmp.path().join("ctl"),
        "plan_steps",
        1,
        DEPENDENCY_PROMPT,
    );
    let start_out = Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
        .current_dir(&repo)
        .arg("--state-dir")
        .arg(&long_dir)
        .args(["start", "--workflow", wf.to_str().unwrap()])
        .output()
        .expect("run symphony start");
    assert!(
        !start_out.status.success(),
        "start with oversized socket path must fail"
    );
    let start_err = String::from_utf8_lossy(&start_out.stderr);
    assert!(
        start_err.contains("OS Unix socket path limit") && start_err.contains("--state-dir"),
        "expected actionable socket limit error on start, got: {start_err}"
    );
}
