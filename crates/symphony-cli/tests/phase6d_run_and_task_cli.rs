#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, UnixListener};

fn symphony_bin() -> &'static str {
    env!("CARGO_BIN_EXE_symphony")
}

fn write_local_workflow(dir: &Path) -> PathBuf {
    let wf_path = dir.join("WORKFLOW.md");
    let content = r#"---
tracker:
  kind: local
  required_labels: []
workspace:
  root: /tmp/symphony-6d-worktrees
  base_ref: refs/heads/main
polling:
  interval_seconds: 30
agent:
  max_concurrent_agents: 2
  max_concurrent_agents_by_state:
    Open: 2
  max_turns: 4
  max_task_turns: 8
  max_failure_retries: 3
  retry_base_backoff_seconds: 10
  retry_max_backoff_seconds: 300
  inactivity_timeout_seconds: 300
  task_timeout_seconds: 3600
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
Task {{ issue.identifier }}: {{ issue.title }}
"#;
    fs::write(&wf_path, content).expect("write local workflow");
    wf_path
}

fn write_jira_workflow(dir: &Path, jira_base_url: &str) -> PathBuf {
    let wf_path = dir.join("WORKFLOW.md");
    let content = format!(
        r#"---
tracker:
  kind: jira
  required_labels:
    - symphony
  base_url: {jira_base_url}
  project: ENG
  email_env: TEST_JIRA_6D_EMAIL
  api_token_env: TEST_JIRA_6D_TOKEN
workspace:
  root: /tmp/symphony-6d-jira-worktrees
  base_ref: refs/heads/main
polling:
  interval_seconds: 30
agent:
  max_concurrent_agents: 1
  max_turns: 2
  max_task_turns: 4
  max_failure_retries: 1
  retry_base_backoff_seconds: 5
  retry_max_backoff_seconds: 30
  inactivity_timeout_seconds: 60
  task_timeout_seconds: 300
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - /usr/bin/true
---
Task {{{{ issue.identifier }}}}: {{{{ issue.title }}}}
"#
    );
    fs::write(&wf_path, content).expect("write jira workflow");
    wf_path
}

fn run_cli(state_dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
        .arg("--state-dir")
        .arg(state_dir)
        .args(args)
        .output()
        .expect("execute symphony cli")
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
        .expect("execute symphony cli in dir")
}

fn run_cli_json(state_dir: &Path, args: &[&str]) -> Value {
    let out = run_cli(state_dir, args);
    assert!(
        out.status.success(),
        "cli {:?} failed:\nstdout={}\nstderr={}",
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

struct ServiceGuard {
    state_dir: PathBuf,
    child: Option<Child>,
}

impl ServiceGuard {
    fn spawn(state_dir: &Path, workflow_path: &Path, worker_mode: &str) -> Self {
        let child = Command::new(symphony_bin())
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .arg("--state-dir")
            .arg(state_dir)
            .args([
                "start",
                "--workflow",
                workflow_path.to_str().unwrap(),
                "--test-worker",
                worker_mode,
            ])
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

    fn spawn_jira(cwd: &Path, state_dir: &Path, workflow_path: &Path) -> Self {
        let child = Command::new(symphony_bin())
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .current_dir(cwd)
            .env("TEST_JIRA_6D_EMAIL", "bot@example.invalid")
            .env("TEST_JIRA_6D_TOKEN", "fake-jira-token-6d")
            .arg("--state-dir")
            .arg(state_dir)
            .args([
                "start",
                "--workflow",
                workflow_path.to_str().unwrap(),
                "--test-worker",
                "hold",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn jira symphony start");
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
            "stop failed:\nstdout={}\nstderr={}",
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

fn wait_for_journal_state(state_dir: &Path, task_ref: &str, expected: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut last = Value::Null;
    while Instant::now() < deadline {
        let out = run_cli(state_dir, &["task", "show", task_ref, "--json"]);
        if out.status.success()
            && let Ok(val) = serde_json::from_slice::<Value>(&out.stdout)
        {
            if val["journal_state"].as_str() == Some(expected) {
                return val;
            }
            last = val;
        }
        thread::sleep(Duration::from_millis(30));
    }
    panic!("task `{task_ref}` did not reach journal_state `{expected}` within 10s; last={last}");
}

#[test]
fn a_e_d_h_run_offline_plan_dedupe_reserved_label_and_restart_survival() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = write_local_workflow(tmp.path());

    // (a) `run "text"` offline creates a task with expected title (leading `#`s stripped)
    //     and verbatim description, prints id/identifier and `symphony start` guidance.
    let req_text = "\n### Add /healthz endpoint\n\nReturn 200 OK with build version.\n";
    let human_run = run_cli(
        &state_dir,
        &["run", "--priority", "2", "--mode", "supervised", req_text],
    );
    assert!(
        human_run.status.success(),
        "offline run failed: {}",
        String::from_utf8_lossy(&human_run.stderr)
    );
    let stdout = String::from_utf8_lossy(&human_run.stdout);
    assert!(
        stdout.contains("SYM-1"),
        "expected identifier in output: {stdout}"
    );
    assert!(
        stdout.contains("task-"),
        "expected task id in output: {stdout}"
    );
    assert!(
        stdout.contains("queued") && stdout.contains("symphony start"),
        "offline output must mention queued and `symphony start`, got: {stdout}"
    );

    let show1 = run_cli_json(&state_dir, &["task", "show", "SYM-1", "--json"]);
    assert_eq!(show1["task"]["title"], "Add /healthz endpoint");
    assert_eq!(show1["task"]["description"], req_text);
    assert_eq!(show1["task"]["priority"], 2);
    assert_eq!(show1["journal"]["effective_mode"], "supervised");

    // Multi-byte UTF-8 long requirement title truncates cleanly at a char boundary.
    let long_utf8 = format!("{} — details", "é".repeat(80));
    let long_out = run_cli_json(&state_dir, &["run", &long_utf8, "--json"]);
    let derived_title = long_out["task"]["title"].as_str().unwrap();
    assert!(
        derived_title.len() <= 120 && !derived_title.is_empty(),
        "title should be bounded to <= 120 bytes: len={}",
        derived_title.len()
    );
    assert_eq!(long_out["task"]["description"], long_utf8);

    // Survives a service start -> stop -> restart cycle.
    {
        let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "hold");
        let live_show = run_cli_json(&state_dir, &["task", "show", "SYM-1", "--json"]);
        assert_eq!(live_show["service_running"], true);
        assert_eq!(live_show["task"]["title"], "Add /healthz endpoint");
        assert_eq!(live_show["task"]["description"], req_text);
        svc.stop_cleanly();
    }
    let after_stop = run_cli_json(&state_dir, &["task", "show", "SYM-1", "--json"]);
    assert_eq!(after_stop["service_running"], false);
    assert_eq!(after_stop["task"]["title"], "Add /healthz endpoint");
    assert_eq!(after_stop["task"]["description"], req_text);

    // (d) `run --plan` with a heading, without a heading, missing file, oversized file, non-UTF-8 file.
    let plan_with_heading = tmp.path().join("ignored-stem.md");
    let heading_content = "```bash\n# not a heading inside code fence\n```\n\n# Ship OAuth Login\n\nImplement PKCE flow.\n";
    fs::write(&plan_with_heading, heading_content).unwrap();
    let plan1 = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_with_heading.to_str().unwrap(),
            "--label",
            "auth",
            "--dep",
            "SYM-1",
            "--json",
        ],
    );
    assert_eq!(plan1["task"]["title"], "Ship OAuth Login");
    assert_eq!(plan1["task"]["description"], heading_content);
    assert_eq!(plan1["task"]["labels"], json!(["auth"]));
    assert_eq!(plan1["task"]["dependencies"].as_array().unwrap().len(), 1);

    let plan_no_heading = tmp.path().join("migrate-cache-layer.md");
    let no_heading_content = "## Subheading only\n\nSwap in-memory map for LRU.\n";
    fs::write(&plan_no_heading, no_heading_content).unwrap();
    let plan2 = run_cli_json(
        &state_dir,
        &["run", "--plan", plan_no_heading.to_str().unwrap(), "--json"],
    );
    assert_eq!(plan2["task"]["title"], "migrate-cache-layer");
    assert_eq!(plan2["task"]["description"], no_heading_content);

    let missing_plan = run_cli(
        &state_dir,
        &[
            "run",
            "--plan",
            tmp.path().join("missing.md").to_str().unwrap(),
        ],
    );
    assert!(!missing_plan.status.success(), "missing plan must fail");
    let missing_err = String::from_utf8_lossy(&missing_plan.stderr).to_lowercase();
    assert!(
        missing_err.contains("plan file") || missing_err.contains("no such file"),
        "expected clear missing-file error, got: {missing_err}"
    );

    let oversized_plan = tmp.path().join("oversized.md");
    fs::write(&oversized_plan, vec![b'a'; 300 * 1024]).unwrap();
    let oversized_out = run_cli(
        &state_dir,
        &["run", "--plan", oversized_plan.to_str().unwrap()],
    );
    assert!(!oversized_out.status.success(), "oversized plan must fail");
    let oversized_err = String::from_utf8_lossy(&oversized_out.stderr).to_lowercase();
    assert!(
        oversized_err.contains("too large") || oversized_err.contains("maximum size"),
        "expected clear oversized error, got: {oversized_err}"
    );

    let non_utf8_plan = tmp.path().join("binary.md");
    fs::write(&non_utf8_plan, [0xff, 0xfe, 0x00, 0x80]).unwrap();
    let non_utf8_out = run_cli(
        &state_dir,
        &["run", "--plan", non_utf8_plan.to_str().unwrap()],
    );
    assert!(!non_utf8_out.status.success(), "non-UTF-8 plan must fail");
    let non_utf8_err = String::from_utf8_lossy(&non_utf8_out.stderr).to_lowercase();
    assert!(
        non_utf8_err.contains("utf-8"),
        "expected clear non-UTF-8 error, got: {non_utf8_err}"
    );

    // Passing both requirement text and `--plan`, or neither, must fail.
    assert!(
        !run_cli(
            &state_dir,
            &[
                "run",
                "inline text",
                "--plan",
                plan_with_heading.to_str().unwrap()
            ]
        )
        .status
        .success()
    );
    assert!(!run_cli(&state_dir, &["run"]).status.success());

    // (e) `--id` dedupe returns the exact same task instead of creating a duplicate.
    let dedupe1 = run_cli_json(
        &state_dir,
        &[
            "run",
            "--id",
            "req-dedupe-1",
            "Idempotent requirement",
            "--json",
        ],
    );
    assert_eq!(dedupe1["replayed"], false);
    let dedupe2 = run_cli_json(
        &state_dir,
        &[
            "run",
            "--id",
            "req-dedupe-1",
            "Idempotent requirement",
            "--json",
        ],
    );
    assert_eq!(dedupe2["replayed"], true);
    assert_eq!(dedupe2["task"]["id"], dedupe1["task"]["id"]);
    assert_eq!(dedupe2["task"]["identifier"], dedupe1["task"]["identifier"]);

    // (h) User labels starting with `__symphony:` are ordinary user labels and NEVER create
    //     a draft or setup-pending hold via `task add`, `run`, or `task edit`.
    let lbl_add = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--title",
            "Opaque prefix add",
            "--label",
            "__symphony:draft",
            "--json",
        ],
    );
    assert_eq!(lbl_add["task"]["labels"], json!(["__symphony:draft"]));
    assert_eq!(lbl_add["task"]["dispatchability"]["status"], "eligible");
    let lbl_add_id = lbl_add["task"]["identifier"].as_str().unwrap().to_owned();
    assert!(
        !run_cli(&state_dir, &["task", "start", &lbl_add_id])
            .status
            .success(),
        "non-draft task with __symphony:draft user label must not be startable as a draft"
    );

    let lbl_run = run_cli_json(
        &state_dir,
        &[
            "run",
            "--label",
            "__symphony:setup_pending",
            "Opaque prefix run",
            "--json",
        ],
    );
    assert_eq!(
        lbl_run["task"]["labels"],
        json!(["__symphony:setup_pending"])
    );
    assert_eq!(lbl_run["task"]["dispatchability"]["status"], "eligible");

    let lbl_edit = run_cli_json(
        &state_dir,
        &[
            "task",
            "edit",
            "SYM-1",
            "--label",
            "__symphony:draft",
            "--json",
        ],
    );
    assert_eq!(lbl_edit["task"]["labels"], json!(["__symphony:draft"]));
    assert_eq!(lbl_edit["task"]["dispatchability"]["status"], "eligible");
}

#[test]
fn b_c_g_live_dispatch_draft_review_start_idempotent_and_aliases() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = write_local_workflow(tmp.path());

    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "complete-review");

    // (b) Live `run` is dispatched by the existing scheduler.
    let live_run = run_cli_json(&state_dir, &["run", "Build metrics exporter", "--json"]);
    assert_eq!(live_run["service_running"], true);
    let live_id = live_run["task"]["identifier"].as_str().unwrap().to_owned();
    let reviewed = wait_for_journal_state(&state_dir, &live_id, "HumanReview");
    assert_eq!(reviewed["task"]["title"], "Build metrics exporter");

    // (g) `tasks list` visible alias works identically to `task list`.
    let tasks_list = run_cli_json(&state_dir, &["tasks", "list", "--json"]);
    assert_eq!(tasks_list["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(tasks_list["tasks"][0]["task"]["identifier"], live_id);

    // (g) `task resume` alias for `task retry` works with the same semantics.
    let resumed = run_cli_json(
        &state_dir,
        &[
            "task",
            "resume",
            &live_id,
            "--changes",
            "Add histogram buckets",
            "--json",
        ],
    );
    assert_eq!(resumed["task"]["identifier"], live_id);
    // Worker runs again and returns to HumanReview on generation 2.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let tv = run_cli_json(&state_dir, &["task", "show", &live_id, "--json"]);
        if tv["journal_state"] == "HumanReview"
            && tv["journal"]["current_generation"].as_u64().unwrap_or(0) >= 2
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "resumed task did not complete generation 2: {tv}"
        );
        thread::sleep(Duration::from_millis(30));
    }

    // (c) `run --review` creates a draft task that is NOT dispatched until `task start`.
    let draft = run_cli_json(
        &state_dir,
        &[
            "run",
            "--review",
            "--label",
            "api",
            "Review before running",
            "--json",
        ],
    );
    let draft_id = draft["task"]["identifier"].as_str().unwrap().to_owned();
    assert_eq!(draft["task"]["dispatchability"]["status"], "ineligible");
    assert!(
        draft["task"]["dispatchability"]["reason"]
            .as_str()
            .unwrap()
            .contains("draft"),
        "expected draft ineligible reason, got: {}",
        draft["task"]["dispatchability"]
    );
    assert_eq!(draft["task"]["labels"], json!(["api"]));

    // Wait briefly to confirm scheduler does NOT dispatch the draft.
    thread::sleep(Duration::from_millis(250));
    let still_draft = run_cli_json(&state_dir, &["task", "show", &draft_id, "--json"]);
    assert_eq!(still_draft["journal_state"], "Queued");
    assert_eq!(
        still_draft["task"]["dispatchability"]["status"],
        "ineligible"
    );

    // Non-draft Open task refuses `task start`.
    let non_draft_start = run_cli(&state_dir, &["task", "start", &live_id]);
    assert!(
        !non_draft_start.status.success(),
        "non-draft start must fail"
    );
    assert!(
        String::from_utf8_lossy(&non_draft_start.stderr)
            .to_lowercase()
            .contains("not a draft")
    );

    // Edit the draft (including labels) before starting -> remains draft!
    let edited_draft = run_cli_json(
        &state_dir,
        &[
            "task",
            "edit",
            &draft_id,
            "--title",
            "Reviewed and ready",
            "--label",
            "reviewed",
            "--json",
        ],
    );
    assert_eq!(edited_draft["task"]["title"], "Reviewed and ready");
    assert_eq!(edited_draft["task"]["labels"], json!(["reviewed"]));
    assert_eq!(
        edited_draft["task"]["dispatchability"]["status"],
        "ineligible"
    );

    // Release the draft with `task start` -> now dispatched!
    let started1 = run_cli_json(&state_dir, &["task", "start", &draft_id, "--json"]);
    assert_eq!(started1["task"]["dispatchability"]["status"], "eligible");

    // Calling `task start` a second time is idempotent.
    let started2 = run_cli_json(&state_dir, &["task", "start", &draft_id, "--json"]);
    assert_eq!(started2["task"]["dispatchability"]["status"], "eligible");

    // Now the scheduler dispatches it to HumanReview.
    let draft_reviewed = wait_for_journal_state(&state_dir, &draft_id, "HumanReview");
    assert_eq!(draft_reviewed["task"]["title"], "Reviewed and ready");

    // Mark Done -> terminal task refuses `task start`.
    let _done = run_cli_json(&state_dir, &["task", "done", &draft_id, "--json"]);
    let terminal_start = run_cli(&state_dir, &["task", "start", &draft_id]);
    assert!(
        !terminal_start.status.success(),
        "terminal task must refuse task start"
    );
    assert!(
        String::from_utf8_lossy(&terminal_start.stderr)
            .to_lowercase()
            .contains("terminal")
    );

    svc.stop_cleanly();
}

#[test]
fn f_task_edit_happy_path_stale_revision_and_refusal_while_running() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = write_local_workflow(tmp.path());

    // Offline create + happy-path edit (including `--description-file`) + StaleRevision.
    let created = run_cli_json(&state_dir, &["run", "--review", "Initial title", "--json"]);
    let task_id = created["task"]["identifier"].as_str().unwrap().to_owned();
    let rev1 = created["task"]["revision"].as_u64().unwrap();

    let desc_file = tmp.path().join("updated-desc.md");
    let desc_content = "# Updated Spec\n\nDetailed criteria.\n";
    fs::write(&desc_file, desc_content).unwrap();

    // Stale expected-revision fails.
    let stale_out = run_cli(
        &state_dir,
        &[
            "task",
            "edit",
            &task_id,
            "--title",
            "Should fail",
            "--expected-revision",
            "999",
        ],
    );
    assert!(!stale_out.status.success(), "stale revision must fail");
    assert!(
        String::from_utf8_lossy(&stale_out.stderr)
            .to_lowercase()
            .contains("stale revision")
    );

    // Matching expected-revision succeeds and bumps revision.
    let edited = run_cli_json(
        &state_dir,
        &[
            "task",
            "edit",
            &task_id,
            "--title",
            "Edited title",
            "--description-file",
            desc_file.to_str().unwrap(),
            "--priority",
            "1",
            "--label",
            "backend",
            "--provider",
            "codex",
            "--category",
            "core",
            "--expected-revision",
            &rev1.to_string(),
            "--json",
        ],
    );
    assert_eq!(edited["task"]["title"], "Edited title");
    assert_eq!(edited["task"]["description"], desc_content);
    assert_eq!(edited["task"]["priority"], 1);
    assert_eq!(edited["task"]["labels"], json!(["backend"]));
    assert_eq!(edited["task"]["provider"], "codex");
    assert_eq!(edited["task"]["category"], "core");
    assert_eq!(edited["task"]["revision"], rev1 + 1);

    // Replaying the old revision after edit fails with StaleRevision.
    let replay_stale = run_cli(
        &state_dir,
        &[
            "task",
            "edit",
            &task_id,
            "--title",
            "Stale replay",
            "--expected-revision",
            &rev1.to_string(),
        ],
    );
    assert!(!replay_stale.status.success());

    // Start live service in `hold` mode, release draft so it transitions to `Running`,
    // then verify `task edit` is refused clearly while running.
    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "hold");
    let _started = run_cli_json(&state_dir, &["task", "start", &task_id, "--json"]);
    let _running = wait_for_journal_state(&state_dir, &task_id, "Running");

    let running_edit = run_cli(
        &state_dir,
        &["task", "edit", &task_id, "--title", "Cannot edit running"],
    );
    assert!(
        !running_edit.status.success(),
        "editing a running task must be refused"
    );
    let stderr = String::from_utf8_lossy(&running_edit.stderr).to_lowercase();
    assert!(
        stderr.contains("claimed or running") || stderr.contains("running"),
        "expected running refusal message, got: {stderr}"
    );

    svc.stop_cleanly();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jira_refuses_run_task_edit_and_task_start_online_and_offline() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");

    // Minimal loopback Jira Cloud fixture returning an empty issue list.
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind jira fixture");
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf).await;
                let body = r#"{"issues":[],"isLast":true}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });

    let workflow_path = write_jira_workflow(tmp.path(), &format!("http://{addr}"));

    // Online refusals while Jira service is running.
    let mut svc = ServiceGuard::spawn_jira(tmp.path(), &state_dir, &workflow_path);
    for (label, args) in [
        ("online run", vec!["run", "Should be refused"]),
        (
            "online task edit",
            vec!["task", "edit", "10042", "--title", "Nope"],
        ),
        ("online task start", vec!["task", "start", "10042"]),
    ] {
        let out = run_cli_in_dir(tmp.path(), &state_dir, &args);
        assert!(!out.status.success(), "{label} must fail under kind: jira");
        let stderr = String::from_utf8_lossy(&out.stderr).to_lowercase();
        assert!(
            stderr.contains("local tracker") && stderr.contains("read-only"),
            "{label} must match task add refusal style, got: {stderr}"
        );
    }
    svc.stop_cleanly();

    // Offline refusals after Jira service stops.
    for (label, args) in [
        ("offline run", vec!["run", "Should be refused offline"]),
        (
            "offline task edit",
            vec!["task", "edit", "10042", "--title", "Nope"],
        ),
        ("offline task start", vec!["task", "start", "10042"]),
    ] {
        let out = run_cli_in_dir(tmp.path(), &state_dir, &args);
        assert!(!out.status.success(), "{label} must fail under kind: jira");
        let stderr = String::from_utf8_lossy(&out.stderr).to_lowercase();
        assert!(
            stderr.contains("local tracker") && stderr.contains("read-only"),
            "{label} must match task add refusal style, got: {stderr}"
        );
    }

    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn version_skew_draft_fails_closed_against_pre_6d_service() {
    // Mirrors the exact pre-6D `IpcRequest` enum at commit 444097b:
    // `TaskAdd` ignores unknown fields like `draft`, and there is no `TaskAddDraft` variant.
    #[derive(Debug, Deserialize)]
    #[serde(tag = "op", rename_all = "snake_case")]
    #[allow(dead_code)]
    enum Pre6dIpcRequest {
        Status,
        TaskAdd {
            input: Box<symphony_trackers::CreateTaskInput>,
            #[serde(default)]
            mode: Option<symphony_core::ExecutionMode>,
            #[serde(default)]
            owner: Option<symphony_core::TaskOwner>,
            #[serde(default)]
            parent: Option<String>,
            #[serde(default)]
            workspace_key: Option<String>,
        },
    }

    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&state_dir).expect("create state_dir");
    let socket_path = state_dir.join("ctl.sock");
    let listener = UnixListener::bind(&socket_path).expect("bind mock pre-6d ctl.sock");

    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let (reader, mut writer) = stream.into_split();
                let mut line = String::new();
                let mut buf = BufReader::new(reader);
                if buf.read_line(&mut line).await.unwrap_or(0) == 0 {
                    return;
                }
                let resp = match serde_json::from_str::<Pre6dIpcRequest>(&line) {
                    Ok(Pre6dIpcRequest::TaskAdd { input, .. }) => json!({
                        "status": "ok",
                        "data": {
                            "service_running": true,
                            "replayed": false,
                            "task": {
                                "tracker_id": "local",
                                "id": "task-pre6d-1",
                                "identifier": "SYM-1",
                                "title": input.title,
                                "description": input.description,
                                "state": "Open",
                                "revision": 1,
                                "created_at": null,
                                "updated_at": null,
                                "priority": input.priority,
                                "labels": input.labels,
                                "dependencies": [],
                                "dispatchability": { "status": "eligible" }
                            }
                        }
                    }),
                    Ok(Pre6dIpcRequest::Status) => json!({ "status": "ok", "data": {} }),
                    Err(err) => json!({
                        "status": "err",
                        "code": "invalid_request",
                        "retryable": false,
                        "message": err.to_string()
                    }),
                };
                let mut encoded = serde_json::to_string(&resp).unwrap();
                encoded.push('\n');
                let _ = writer.write_all(encoded.as_bytes()).await;
                let _ = writer.shutdown().await;
            });
        }
    });

    // Draft submission (`run --review`) MUST fail closed against a pre-6D service instead of
    // being silently queued as a normal non-draft task.
    let state_dir_draft = state_dir.clone();
    let draft_out = tokio::task::spawn_blocking(move || {
        run_cli(
            &state_dir_draft,
            &["run", "--review", "Must fail closed on pre-6D service"],
        )
    })
    .await
    .expect("join draft cli");
    assert!(
        !draft_out.status.success(),
        "draft submission must fail closed on a pre-6D service; stdout={}, stderr={}",
        String::from_utf8_lossy(&draft_out.stdout),
        String::from_utf8_lossy(&draft_out.stderr)
    );
    let draft_err = String::from_utf8_lossy(&draft_out.stderr).to_lowercase();
    assert!(
        draft_err.contains("task_add_draft") || draft_err.contains("invalid_request"),
        "expected fail-closed unknown-variant error, got: {draft_err}"
    );

    // Plain non-draft `run` stays on existing `task_add` op and remains compatible.
    let state_dir_plain = state_dir.clone();
    let plain_out = tokio::task::spawn_blocking(move || {
        run_cli(
            &state_dir_plain,
            &["run", "Plain task still compatible", "--json"],
        )
    })
    .await
    .expect("join plain cli");
    assert!(
        plain_out.status.success(),
        "plain run should remain compatible with pre-6D `task_add`; stderr={}",
        String::from_utf8_lossy(&plain_out.stderr)
    );
    let plain_json: Value = serde_json::from_slice(&plain_out.stdout).expect("plain json");
    assert_eq!(plain_json["task"]["title"], "Plain task still compatible");

    server.abort();
}

#[test]
fn task_edit_refused_in_human_review_and_draft_replay_after_start() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = write_local_workflow(tmp.path());

    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "complete-review");

    // Create a keyed draft, start it, and replay the exact same `run --review --id KEY`.
    let draft = run_cli_json(
        &state_dir,
        &[
            "run",
            "--review",
            "--id",
            "keyed-review-replay",
            "--label",
            "cli",
            "Keyed review task",
            "--json",
        ],
    );
    assert_eq!(draft["replayed"], false);
    let ident = draft["task"]["identifier"].as_str().unwrap().to_owned();

    let started = run_cli_json(&state_dir, &["task", "start", &ident, "--json"]);
    assert_eq!(started["task"]["dispatchability"]["status"], "eligible");

    // Replay identical `run --review --id KEY` after `task start` -> must replay cleanly, not conflict.
    let replayed = run_cli_json(
        &state_dir,
        &[
            "run",
            "--review",
            "--id",
            "keyed-review-replay",
            "--label",
            "cli",
            "Keyed review task",
            "--json",
        ],
    );
    assert_eq!(replayed["replayed"], true);
    assert_eq!(replayed["task"]["id"], draft["task"]["id"]);
    assert_eq!(replayed["task"]["dispatchability"]["status"], "eligible");

    // Wait for task to reach HumanReview with a passing verification record.
    let _hr = wait_for_journal_state(&state_dir, &ident, "HumanReview");

    // `task edit` in HumanReview must be refused with guidance pointing to `task retry --changes`.
    let edit_hr = run_cli(
        &state_dir,
        &["task", "edit", &ident, "--title", "Mutated in HumanReview"],
    );
    assert!(
        !edit_hr.status.success(),
        "task edit in HumanReview must fail"
    );
    let stderr = String::from_utf8_lossy(&edit_hr.stderr);
    assert!(
        stderr.contains("HumanReview")
            && stderr.contains("task retry")
            && stderr.contains("--changes"),
        "expected HumanReview refusal pointing to `task retry --changes`, got: {stderr}"
    );

    svc.stop_cleanly();
}

#[test]
fn keyed_add_replay_recovers_missing_interaction_init_online_and_offline() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = write_local_workflow(tmp.path());

    // Keep a draft blocker task Open so contenders cannot be claimed by the scheduler
    // while we exercise failed interaction init and replay recovery.
    let blocker = run_cli_json(&state_dir, &["run", "--review", "Blocker draft", "--json"]);
    let blocker_id = blocker["task"]["identifier"].as_str().unwrap().to_owned();

    // --- Online path (`service.rs`) ---
    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "hold");

    let holder_online = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--title",
            "Online workspace holder",
            "--owner",
            "human",
            "--workspace-key",
            "ws-online",
            "--json",
        ],
    );
    let holder_online_id = holder_online["task"]["identifier"]
        .as_str()
        .unwrap()
        .to_owned();

    // First attempt: tracker row commits, interaction init fails with OwnershipConflict.
    let contender_args_online = [
        "task",
        "add",
        "--id",
        "keyed-init-online",
        "--title",
        "Online contender",
        "--depends-on",
        &blocker_id,
        "--mode",
        "supervised",
        "--owner",
        "human",
        "--workspace-key",
        "ws-online",
        "--json",
    ];
    let first_fail = run_cli(&state_dir, &contender_args_online);
    assert!(
        !first_fail.status.success(),
        "first add must fail on workspace_key conflict"
    );

    // Retry while holder still owns `ws-online`: must STILL fail rather than silently replaying
    // with missing mode/owner/workspace_key!
    let second_fail = run_cli(&state_dir, &contender_args_online);
    assert!(
        !second_fail.status.success(),
        "replay while interaction init is still failing must NOT report success; stdout={}",
        String::from_utf8_lossy(&second_fail.stdout)
    );

    // Cancel holder so `ws-online` is released, then retry the exact same keyed add.
    let _canceled = run_cli_json(&state_dir, &["task", "cancel", &holder_online_id, "--json"]);
    let recovered = run_cli_json(&state_dir, &contender_args_online);
    assert_eq!(recovered["replayed"], true);
    let show_online = run_cli_json(&state_dir, &["task", "show", "keyed-init-online", "--json"]);
    assert_eq!(show_online["journal"]["effective_mode"], "supervised");
    assert_eq!(show_online["journal"]["owner"], "human");
    assert_eq!(show_online["journal"]["edit_workspace_key"], "ws-online");
    assert_eq!(show_online["journal_state"], "AwaitingHuman");

    // Once initialized, changing mode and replaying again must NOT clobber the existing journal row.
    let _mode_changed = run_cli_json(
        &state_dir,
        &["task", "mode", "keyed-init-online", "auto", "--json"],
    );
    let replay_after_init = run_cli_json(&state_dir, &contender_args_online);
    assert_eq!(replay_after_init["replayed"], true);
    let show_after = run_cli_json(&state_dir, &["task", "show", "keyed-init-online", "--json"]);
    assert_eq!(show_after["journal"]["effective_mode"], "auto");

    svc.stop_cleanly();

    // --- Offline path (`main.rs`) ---
    let holder_offline = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--title",
            "Offline workspace holder",
            "--owner",
            "human",
            "--workspace-key",
            "ws-offline",
            "--json",
        ],
    );
    let holder_offline_id = holder_offline["task"]["identifier"]
        .as_str()
        .unwrap()
        .to_owned();

    let contender_args_offline = [
        "task",
        "add",
        "--id",
        "keyed-init-offline",
        "--title",
        "Offline contender",
        "--depends-on",
        &blocker_id,
        "--mode",
        "supervised",
        "--owner",
        "human",
        "--workspace-key",
        "ws-offline",
        "--json",
    ];
    assert!(
        !run_cli(&state_dir, &contender_args_offline)
            .status
            .success(),
        "first offline add must fail on workspace_key conflict"
    );
    let retry_offline_while_held = run_cli(&state_dir, &contender_args_offline);
    assert!(
        !retry_offline_while_held.status.success(),
        "offline replay while interaction init still conflicts must NOT succeed; stdout={}",
        String::from_utf8_lossy(&retry_offline_while_held.stdout)
    );

    // Release `ws-offline` by canceling holder via a brief live service, then stop it and retry offline.
    {
        let mut brief_svc = ServiceGuard::spawn(&state_dir, &workflow_path, "hold");
        let _ = run_cli_json(
            &state_dir,
            &["task", "cancel", &holder_offline_id, "--json"],
        );
        brief_svc.stop_cleanly();
    }

    let recovered_offline = run_cli_json(&state_dir, &contender_args_offline);
    assert_eq!(recovered_offline["service_running"], false);
    assert_eq!(recovered_offline["replayed"], true);
    let show_offline = run_cli_json(
        &state_dir,
        &["task", "show", "keyed-init-offline", "--json"],
    );
    assert_eq!(show_offline["journal"]["effective_mode"], "supervised");
    assert_eq!(show_offline["journal"]["owner"], "human");
    assert_eq!(show_offline["journal"]["edit_workspace_key"], "ws-offline");
    assert_eq!(show_offline["journal_state"], "AwaitingHuman");
}

#[test]
fn plan_heading_respects_commonmark_fence_char_and_length() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");

    // 4-backtick fence containing a 3-backtick inner block and `# Fake heading`.
    let plan_nested_backticks = tmp.path().join("nested-backticks.md");
    fs::write(
        &plan_nested_backticks,
        concat!(
            "````markdown\n",
            "```bash\n",
            "# Fake heading inside 4-backtick fence\n",
            "```\n",
            "# Still inside 4-backtick fence\n",
            "````\n\n",
            "# Real Heading After 4-Backtick Fence\n",
        ),
    )
    .unwrap();
    let out1 = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_nested_backticks.to_str().unwrap(),
            "--json",
        ],
    );
    assert_eq!(out1["task"]["title"], "Real Heading After 4-Backtick Fence");

    // Tilde fence (`~~~~`) containing backtick fence and shorter tilde fence (`~~~`).
    let plan_tilde = tmp.path().join("tilde-fence.md");
    fs::write(
        &plan_tilde,
        concat!(
            "~~~~markdown\n",
            "```\n",
            "# Fake heading after backticks inside tilde fence\n",
            "~~~\n",
            "# Fake heading after shorter tilde fence\n",
            "~~~~~\n\n",
            "# Real Heading After Tilde Fence\n",
        ),
    )
    .unwrap();
    let out2 = run_cli_json(
        &state_dir,
        &["run", "--plan", plan_tilde.to_str().unwrap(), "--json"],
    );
    assert_eq!(out2["task"]["title"], "Real Heading After Tilde Fence");

    // Closing fence with info string must not close the fence.
    let plan_info_close = tmp.path().join("info-close.md");
    fs::write(
        &plan_info_close,
        concat!(
            "```markdown\n",
            "```rust\n",
            "# Fake heading after info-string line\n",
            "```\n\n",
            "# Real Heading After Info Line\n",
        ),
    )
    .unwrap();
    let out3 = run_cli_json(
        &state_dir,
        &["run", "--plan", plan_info_close.to_str().unwrap(), "--json"],
    );
    assert_eq!(out3["task"]["title"], "Real Heading After Info Line");

    // CommonMark indentation rules: fences may be indented at most 3 spaces.
    // A 4-space-indented ``` line is an indented code block, NOT an opening fence.
    let plan_indented_open = tmp.path().join("indented-open.md");
    fs::write(
        &plan_indented_open,
        concat!(
            "    ```\n",
            "    # Indented code comment, not an ATX heading\n",
            "\n",
            "# Real Heading After 4-Space Fence\n",
        ),
    )
    .unwrap();
    let out4 = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_indented_open.to_str().unwrap(),
            "--json",
        ],
    );
    assert_eq!(out4["task"]["title"], "Real Heading After 4-Space Fence");

    // A 4-space-indented closing fence inside an open fence does NOT close it.
    let plan_indented_close = tmp.path().join("indented-close.md");
    fs::write(
        &plan_indented_close,
        concat!(
            "   ```markdown\n",
            "    ```\n",
            "# Fake heading after 4-space close attempt\n",
            "   ```\n\n",
            "# Real Heading After 3-Space Close\n",
        ),
    )
    .unwrap();
    let out5 = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_indented_close.to_str().unwrap(),
            "--json",
        ],
    );
    assert_eq!(out5["task"]["title"], "Real Heading After 3-Space Close");

    // A tab-indented fence is also 4+ columns and does NOT open a fence.
    let plan_tab_open = tmp.path().join("tab-open.md");
    fs::write(
        &plan_tab_open,
        concat!("\t```\n\n", "# Real Heading After Tab Fence\n"),
    )
    .unwrap();
    let out6 = run_cli_json(
        &state_dir,
        &["run", "--plan", plan_tab_open.to_str().unwrap(), "--json"],
    );
    assert_eq!(out6["task"]["title"], "Real Heading After Tab Fence");
}

#[test]
fn setup_pending_hold_prevents_premature_dispatch_online_and_offline() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = tmp.path().join("WORKFLOW.md");
    fs::write(
        &workflow_path,
        r#"---
tracker:
  kind: local
  required_labels: []
workspace:
  root: /tmp/symphony-6d-worktrees-setup-hold
  base_ref: refs/heads/main
polling:
  interval_seconds: 1
agent:
  max_concurrent_agents: 2
  max_concurrent_agents_by_state:
    Open: 2
  max_turns: 4
  max_task_turns: 8
  max_failure_retries: 3
  retry_base_backoff_seconds: 10
  retry_max_backoff_seconds: 300
  inactivity_timeout_seconds: 300
  task_timeout_seconds: 3600
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
Task {{ issue.identifier }}: {{ issue.title }}
"#,
    )
    .expect("write fast-poll workflow");

    // --- Online (service) path ---
    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "complete-review");

    // Hold a workspace key so subsequent tasks targeting it fail during interaction init.
    let holder_online = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--title",
            "Online workspace holder",
            "--owner",
            "human",
            "--workspace-key",
            "ws-setup-online",
            "--json",
        ],
    );
    let holder_online_id = holder_online["task"]["identifier"]
        .as_str()
        .unwrap()
        .to_owned();

    // Otherwise-ELIGIBLE human task (NO blocking dependency, NO `--review`) whose init fails.
    let human_online_args = [
        "task",
        "add",
        "--id",
        "setup-hold-human-online",
        "--title",
        "Human task without blocker",
        "--label",
        "ops",
        "--mode",
        "supervised",
        "--owner",
        "human",
        "--workspace-key",
        "ws-setup-online",
        "--json",
    ];
    let fail_human = run_cli(&state_dir, &human_online_args);
    assert!(
        !fail_human.status.success(),
        "initial add must fail on workspace_key conflict"
    );

    // Otherwise-ELIGIBLE agent task (NO blocking dependency) whose init fails.
    let agent_online_args = [
        "task",
        "add",
        "--id",
        "setup-hold-agent-online",
        "--title",
        "Agent task without blocker",
        "--mode",
        "supervised",
        "--workspace-key",
        "ws-setup-online",
        "--json",
    ];
    let fail_agent = run_cli(&state_dir, &agent_online_args);
    assert!(
        !fail_agent.status.success(),
        "agent add must fail on workspace_key conflict"
    );

    // Run a normal canary task through the live scheduler to prove polling and dispatch are active.
    let canary = run_cli_json(&state_dir, &["run", "Canary dispatch check", "--json"]);
    let canary_id = canary["task"]["identifier"].as_str().unwrap().to_owned();
    let _canary_done = wait_for_journal_state(&state_dir, &canary_id, "HumanReview");

    // Confirm neither setup-pending task was claimed or dispatched, and internal hold label never leaked.
    let show_human_pending = run_cli_json(
        &state_dir,
        &["task", "show", "setup-hold-human-online", "--json"],
    );
    assert_eq!(show_human_pending["journal"], Value::Null);
    assert_eq!(show_human_pending["journal_state"], "Queued");
    assert_eq!(show_human_pending["task"]["labels"], json!(["ops"]));
    assert_eq!(
        show_human_pending["task"]["dispatchability"]["status"],
        "ineligible"
    );
    assert!(
        show_human_pending["task"]["dispatchability"]["reason"]
            .as_str()
            .unwrap()
            .contains("setup pending"),
        "expected setup pending ineligibility reason, got: {}",
        show_human_pending["task"]["dispatchability"]
    );

    let show_agent_pending = run_cli_json(
        &state_dir,
        &["task", "show", "setup-hold-agent-online", "--json"],
    );
    assert_eq!(show_agent_pending["journal"], Value::Null);
    assert_eq!(show_agent_pending["journal_state"], "Queued");
    assert_eq!(show_agent_pending["task"]["labels"], json!([]));
    assert_eq!(
        show_agent_pending["task"]["dispatchability"]["status"],
        "ineligible"
    );

    // A `--review` task with interaction args stays a draft after setup completes and hold releases.
    let draft_with_mode = run_cli_json(
        &state_dir,
        &[
            "run",
            "--review",
            "--mode",
            "supervised",
            "--label",
            "ux",
            "Draft task with supervised mode",
            "--json",
        ],
    );
    assert_eq!(
        draft_with_mode["task"]["dispatchability"]["status"],
        "ineligible"
    );
    assert!(
        draft_with_mode["task"]["dispatchability"]["reason"]
            .as_str()
            .unwrap()
            .contains("draft"),
        "draft task must remain a draft after setup completes, got: {}",
        draft_with_mode["task"]["dispatchability"]
    );
    assert_eq!(draft_with_mode["task"]["labels"], json!(["ux"]));
    let draft_with_mode_id = draft_with_mode["task"]["identifier"]
        .as_str()
        .unwrap()
        .to_owned();
    let show_draft = run_cli_json(&state_dir, &["task", "show", &draft_with_mode_id, "--json"]);
    assert_eq!(show_draft["journal"]["effective_mode"], "supervised");

    // Cancel holder, then replay human task -> setup completes, hold releases, task stays AwaitingHuman.
    let _ = run_cli_json(&state_dir, &["task", "cancel", &holder_online_id, "--json"]);
    let recovered_human = run_cli_json(&state_dir, &human_online_args);
    assert_eq!(recovered_human["replayed"], true);
    assert_eq!(recovered_human["task"]["labels"], json!(["ops"]));
    assert_eq!(
        recovered_human["task"]["dispatchability"]["status"],
        "eligible"
    );
    let show_human_recovered = run_cli_json(
        &state_dir,
        &["task", "show", "setup-hold-human-online", "--json"],
    );
    assert_eq!(show_human_recovered["journal"]["owner"], "human");
    assert_eq!(
        show_human_recovered["journal"]["effective_mode"],
        "supervised"
    );
    assert_eq!(
        show_human_recovered["journal"]["edit_workspace_key"],
        "ws-setup-online"
    );
    assert_eq!(show_human_recovered["journal_state"], "AwaitingHuman");

    // Cancel the human task to free `ws-setup-online`, then replay the agent task ->
    // setup completes, hold releases, and the live scheduler dispatches it to HumanReview.
    let _ = run_cli_json(
        &state_dir,
        &["task", "cancel", "setup-hold-human-online", "--json"],
    );
    let recovered_agent = run_cli_json(&state_dir, &agent_online_args);
    assert_eq!(recovered_agent["replayed"], true);
    assert_eq!(
        recovered_agent["task"]["dispatchability"]["status"],
        "eligible"
    );
    let dispatched_agent =
        wait_for_journal_state(&state_dir, "setup-hold-agent-online", "HumanReview");
    assert_eq!(dispatched_agent["journal"]["effective_mode"], "supervised");
    assert_eq!(
        dispatched_agent["journal"]["edit_workspace_key"],
        "ws-setup-online"
    );

    svc.stop_cleanly();

    // --- Offline (CLI) path ---
    let holder_offline = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--title",
            "Offline workspace holder",
            "--owner",
            "human",
            "--workspace-key",
            "ws-setup-offline",
            "--json",
        ],
    );
    let holder_offline_id = holder_offline["task"]["identifier"]
        .as_str()
        .unwrap()
        .to_owned();

    // Otherwise-ELIGIBLE offline human task (NO blocking dependency) whose init fails.
    let human_offline_args = [
        "task",
        "add",
        "--id",
        "setup-hold-human-offline",
        "--title",
        "Offline human task without blocker",
        "--label",
        "cli",
        "--mode",
        "supervised",
        "--owner",
        "human",
        "--workspace-key",
        "ws-setup-offline",
        "--json",
    ];
    assert!(
        !run_cli(&state_dir, &human_offline_args).status.success(),
        "offline add must fail on workspace_key conflict"
    );

    // Start a live service while the offline task is still setup-pending and run a canary task:
    // the scheduler must NOT claim or dispatch `setup-hold-human-offline`.
    {
        let mut live_check = ServiceGuard::spawn(&state_dir, &workflow_path, "complete-review");
        let canary2 = run_cli_json(&state_dir, &["run", "Offline hold canary", "--json"]);
        let canary2_id = canary2["task"]["identifier"].as_str().unwrap().to_owned();
        let _ = wait_for_journal_state(&state_dir, &canary2_id, "HumanReview");

        let still_held = run_cli_json(
            &state_dir,
            &["task", "show", "setup-hold-human-offline", "--json"],
        );
        assert_eq!(still_held["journal"], Value::Null);
        assert_eq!(still_held["journal_state"], "Queued");
        assert_eq!(still_held["task"]["labels"], json!(["cli"]));
        assert_eq!(
            still_held["task"]["dispatchability"]["status"],
            "ineligible"
        );
        assert!(
            still_held["task"]["dispatchability"]["reason"]
                .as_str()
                .unwrap()
                .contains("setup pending")
        );

        let _ = run_cli_json(
            &state_dir,
            &["task", "cancel", &holder_offline_id, "--json"],
        );
        live_check.stop_cleanly();
    }

    // Replay offline -> completes setup and releases hold.
    let recovered_offline = run_cli_json(&state_dir, &human_offline_args);
    assert_eq!(recovered_offline["service_running"], false);
    assert_eq!(recovered_offline["replayed"], true);
    assert_eq!(recovered_offline["task"]["labels"], json!(["cli"]));
    assert_eq!(
        recovered_offline["task"]["dispatchability"]["status"],
        "eligible"
    );
    let show_offline = run_cli_json(
        &state_dir,
        &["task", "show", "setup-hold-human-offline", "--json"],
    );
    assert_eq!(show_offline["journal"]["owner"], "human");
    assert_eq!(show_offline["journal"]["effective_mode"], "supervised");
    assert_eq!(
        show_offline["journal"]["edit_workspace_key"],
        "ws-setup-offline"
    );
    assert_eq!(show_offline["journal_state"], "AwaitingHuman");

    // Offline `--review` with `--mode supervised` stays draft after setup completes.
    let offline_draft = run_cli_json(
        &state_dir,
        &[
            "run",
            "--review",
            "--mode",
            "supervised",
            "Offline draft with mode",
            "--json",
        ],
    );
    assert_eq!(offline_draft["service_running"], false);
    assert_eq!(
        offline_draft["task"]["dispatchability"]["status"],
        "ineligible"
    );
    assert!(
        offline_draft["task"]["dispatchability"]["reason"]
            .as_str()
            .unwrap()
            .contains("draft")
    );
    assert_eq!(offline_draft["task"]["labels"], json!([]));
}

#[test]
fn keyed_replay_enforces_interaction_options_online_and_offline() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = write_local_workflow(tmp.path());

    // --- Online path ---
    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "hold");

    let parent1 = run_cli_json(
        &state_dir,
        &["task", "add", "--title", "Parent 1", "--json"],
    );
    let parent1_id = parent1["task"]["identifier"].as_str().unwrap().to_owned();
    let parent2 = run_cli_json(
        &state_dir,
        &["task", "add", "--title", "Parent 2", "--json"],
    );
    let parent2_id = parent2["task"]["identifier"].as_str().unwrap().to_owned();

    // 1. Draft created with `--mode auto` rejects keyed replay with `--mode supervised`,
    //    accepts identical replay with `--mode auto`, and still rejects after `task start`.
    let draft_args = [
        "run",
        "--review",
        "--id",
        "draft-mode-online",
        "--mode",
        "auto",
        "Draft mode check",
        "--json",
    ];
    let created_draft = run_cli_json(&state_dir, &draft_args);
    assert_eq!(created_draft["replayed"], false);

    let conflict_draft = run_cli(
        &state_dir,
        &[
            "run",
            "--review",
            "--id",
            "draft-mode-online",
            "--mode",
            "supervised",
            "Draft mode check",
            "--json",
        ],
    );
    assert!(
        !conflict_draft.status.success(),
        "draft replay with different --mode must fail with idempotency conflict; stdout={}",
        String::from_utf8_lossy(&conflict_draft.stdout)
    );
    let conflict_stderr = String::from_utf8_lossy(&conflict_draft.stderr).to_lowercase();
    assert!(
        conflict_stderr.contains("conflict") || conflict_stderr.contains("idempotency"),
        "expected idempotency conflict error, got: {conflict_stderr}"
    );

    let ok_draft_replay = run_cli_json(&state_dir, &draft_args);
    assert_eq!(ok_draft_replay["replayed"], true);
    assert_eq!(ok_draft_replay["task"]["id"], created_draft["task"]["id"]);

    let _ = run_cli_json(
        &state_dir,
        &["task", "start", "draft-mode-online", "--json"],
    );
    let conflict_after_start = run_cli(
        &state_dir,
        &[
            "run",
            "--review",
            "--id",
            "draft-mode-online",
            "--mode",
            "supervised",
            "Draft mode check",
            "--json",
        ],
    );
    assert!(
        !conflict_after_start.status.success(),
        "started draft replay with different --mode must still fail with conflict"
    );
    let ok_after_start = run_cli_json(&state_dir, &draft_args);
    assert_eq!(ok_after_start["replayed"], true);
    let show_draft = run_cli_json(&state_dir, &["task", "show", "draft-mode-online", "--json"]);
    assert_eq!(show_draft["journal"]["effective_mode"], "auto");

    // 2. While setup is pending (workspace conflict), replays with different interaction options
    //    must return IdempotencyConflict and NEVER init or release the hold; identical replay
    //    finishes setup with the ORIGINAL options once the workspace conflict clears.
    let holder = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--title",
            "Online holder",
            "--owner",
            "human",
            "--workspace-key",
            "ws-opt-online",
            "--json",
        ],
    );
    let holder_id = holder["task"]["identifier"].as_str().unwrap().to_owned();

    let orig_pending_args = [
        "task",
        "add",
        "--id",
        "pending-opt-online",
        "--title",
        "Pending option task",
        "--mode",
        "supervised",
        "--owner",
        "human",
        "--parent",
        &parent1_id,
        "--workspace-key",
        "ws-opt-online",
        "--json",
    ];
    assert!(
        !run_cli(&state_dir, &orig_pending_args).status.success(),
        "initial add must fail on workspace conflict"
    );

    // Every single differing interaction option (including switching to a FREE workspace key!)
    // must fail with IdempotencyConflict and leave the task setup-pending.
    let mismatch_cases: Vec<Vec<&str>> = vec![
        vec![
            "task",
            "add",
            "--id",
            "pending-opt-online",
            "--title",
            "Pending option task",
            "--mode",
            "auto",
            "--owner",
            "human",
            "--parent",
            &parent1_id,
            "--workspace-key",
            "ws-opt-online",
            "--json",
        ],
        vec![
            "task",
            "add",
            "--id",
            "pending-opt-online",
            "--title",
            "Pending option task",
            "--mode",
            "supervised",
            "--owner",
            "agent",
            "--parent",
            &parent1_id,
            "--workspace-key",
            "ws-opt-online",
            "--json",
        ],
        vec![
            "task",
            "add",
            "--id",
            "pending-opt-online",
            "--title",
            "Pending option task",
            "--mode",
            "supervised",
            "--owner",
            "human",
            "--parent",
            &parent2_id,
            "--workspace-key",
            "ws-opt-online",
            "--json",
        ],
        vec![
            "task",
            "add",
            "--id",
            "pending-opt-online",
            "--title",
            "Pending option task",
            "--mode",
            "supervised",
            "--owner",
            "human",
            "--parent",
            &parent1_id,
            "--workspace-key",
            "ws-opt-free",
            "--json",
        ],
        vec![
            "task",
            "add",
            "--id",
            "pending-opt-online",
            "--title",
            "Pending option task",
            "--json",
        ],
    ];
    for args in &mismatch_cases {
        let out = run_cli(&state_dir, args);
        assert!(
            !out.status.success(),
            "mismatched setup-pending replay {:?} must fail; stdout={}",
            args,
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8_lossy(&out.stderr).to_lowercase();
        assert!(
            stderr.contains("conflict") || stderr.contains("idempotency"),
            "expected idempotency conflict for {:?}, got: {stderr}",
            args
        );
    }

    // Confirm hold is still active and journal row was NOT initialized.
    let still_pending = run_cli_json(
        &state_dir,
        &["task", "show", "pending-opt-online", "--json"],
    );
    assert_eq!(still_pending["journal"], Value::Null);
    assert_eq!(
        still_pending["task"]["dispatchability"]["status"],
        "ineligible"
    );

    // Release holder and replay with exact original options -> completes setup with ORIGINAL options.
    let _ = run_cli_json(&state_dir, &["task", "cancel", &holder_id, "--json"]);
    let recovered = run_cli_json(&state_dir, &orig_pending_args);
    assert_eq!(recovered["replayed"], true);
    assert_eq!(recovered["task"]["dispatchability"]["status"], "eligible");
    let show_recovered = run_cli_json(
        &state_dir,
        &["task", "show", "pending-opt-online", "--json"],
    );
    assert_eq!(show_recovered["journal"]["effective_mode"], "supervised");
    assert_eq!(show_recovered["journal"]["owner"], "human");
    assert_eq!(
        show_recovered["journal"]["parent_task_id"],
        parent1["task"]["id"]
    );
    assert_eq!(
        show_recovered["journal"]["edit_workspace_key"],
        "ws-opt-online"
    );

    svc.stop_cleanly();

    // --- Offline path ---
    let offline_draft_args = [
        "run",
        "--review",
        "--id",
        "draft-mode-offline",
        "--mode",
        "auto",
        "Offline draft mode check",
        "--json",
    ];
    let offline_draft = run_cli_json(&state_dir, &offline_draft_args);
    assert_eq!(offline_draft["service_running"], false);

    let offline_conflict = run_cli(
        &state_dir,
        &[
            "run",
            "--review",
            "--id",
            "draft-mode-offline",
            "--mode",
            "supervised",
            "Offline draft mode check",
            "--json",
        ],
    );
    assert!(
        !offline_conflict.status.success(),
        "offline draft replay with different --mode must fail with idempotency conflict"
    );
    let offline_ok = run_cli_json(&state_dir, &offline_draft_args);
    assert_eq!(offline_ok["replayed"], true);
}

#[test]
fn task_edit_rejects_routing_fields_during_retry_wait_until_pin_cleared() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = tmp.path().join("WORKFLOW.md");
    fs::write(
        &workflow_path,
        r#"---
tracker:
  kind: local
  required_labels: []
workspace:
  root: /tmp/symphony-6d-worktrees-retry-edit
  base_ref: refs/heads/main
polling:
  interval_seconds: 1
agent:
  max_concurrent_agents: 1
  max_concurrent_agents_by_state:
    Open: 1
  max_turns: 4
  max_task_turns: 8
  max_failure_retries: 3
  retry_base_backoff_seconds: 60
  retry_max_backoff_seconds: 300
  inactivity_timeout_seconds: 300
  task_timeout_seconds: 3600
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
Task {{ issue.identifier }}: {{ issue.title }}
"#,
    )
    .expect("write retry workflow");

    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "fail-transient");
    let created = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--title",
            "Transient retry task",
            "--provider",
            "codex",
            "--json",
        ],
    );
    let ident = created["task"]["identifier"].as_str().unwrap().to_owned();

    // Wait for worker failure to place task into RetryWait with a pinned route.
    let retry_view = wait_for_journal_state(&state_dir, &ident, "RetryWait");
    assert!(
        !retry_view["journal"]["pinned_route"].is_null(),
        "RetryWait task must hold a pinned route"
    );

    // Routing-field edits must be rejected with a message naming `task retry` / `task resume`.
    for bad_args in [
        vec!["task", "edit", &ident, "--provider", "claude"],
        vec!["task", "edit", &ident, "--category", "docs"],
    ] {
        let out = run_cli(&state_dir, &bad_args);
        assert!(
            !out.status.success(),
            "routing edit {:?} must be rejected while route pin exists; stdout={}",
            bad_args,
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("task retry") || stderr.contains("task resume"),
            "expected retry/resume guidance in error, got: {stderr}"
        );
    }

    // Non-routing edits stay allowed during RetryWait.
    let edited_title = run_cli_json(
        &state_dir,
        &[
            "task",
            "edit",
            &ident,
            "--title",
            "Refined during retry",
            "--json",
        ],
    );
    assert_eq!(edited_title["task"]["title"], "Refined during retry");

    // Clearing the pin via `task resume` allows routing edits again.
    let resumed = run_cli_json(&state_dir, &["task", "resume", &ident, "--json"]);
    assert!(resumed["journal"]["pinned_route"].is_null());

    let edited_route = run_cli_json(
        &state_dir,
        &[
            "task",
            "edit",
            &ident,
            "--provider",
            "claude",
            "--category",
            "docs",
            "--json",
        ],
    );
    assert_eq!(edited_route["task"]["provider"], "claude");
    assert_eq!(edited_route["task"]["category"], "docs");

    svc.stop_cleanly();
}

#[test]
fn legacy_v2_keyed_replay_succeeds_without_reinitializing_existing_journal_row() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&state_dir).expect("create state_dir");
    let workflow_path = write_local_workflow(tmp.path());

    // Seed a V2 local_tasks table (no `control_json` column) plus an existing journal row
    // whose ownership was already initialized and handed off to `agent`.
    let db = symphony_core::ProjectDb::open(state_dir.join("symphony.db")).expect("open db");
    let journal = symphony_core::Journal::new(db.clone()).expect("journal init");
    db.interact_blocking::<_, (), symphony_core::DbError>(|conn| {
        conn.execute_batch(
            "CREATE TABLE local_tasks (
                id TEXT PRIMARY KEY,
                identifier TEXT NOT NULL UNIQUE,
                idempotency_key TEXT UNIQUE,
                title TEXT NOT NULL,
                description TEXT,
                state TEXT NOT NULL,
                revision INTEGER NOT NULL DEFAULT 1,
                priority INTEGER,
                labels_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                provider TEXT,
                category TEXT
            );
            CREATE TABLE local_task_seq (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                next_number INTEGER NOT NULL
            );
            CREATE TABLE local_task_dependencies (
                task_id TEXT NOT NULL,
                depends_on_id TEXT NOT NULL,
                PRIMARY KEY (task_id, depends_on_id)
            );
            INSERT INTO schema_versions (component, version, applied_at)
            VALUES ('local_tracker', 2, '2026-01-01T00:00:00Z');
            INSERT INTO local_task_seq (id, next_number) VALUES (1, 2);
            INSERT INTO local_tasks (
                id, identifier, idempotency_key, title, description, state, revision,
                priority, labels_json, provider, category, created_at, updated_at
            ) VALUES (
                'task-v2-cli', 'SYM-1', 'K', 'T', NULL, 'Open', 1,
                NULL, '[]', NULL, NULL, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
            );",
        )?;
        Ok(())
    })
    .expect("seed v2 db");

    let tracker_id = symphony_trackers::LocalTracker::default_tracker_id();
    let task_id = symphony_core::TaskId::new("task-v2-cli").expect("task id");
    let now = chrono::Utc::now();
    journal
        .initialize_task_interaction_blocking(
            &tracker_id,
            &task_id,
            Some(symphony_core::ExecutionMode::Collaborate),
            symphony_core::ExecutionMode::Collaborate,
            symphony_core::TaskOwner::Human,
            None,
            None,
            now,
        )
        .expect("seed journal");
    journal
        .set_task_mode_blocking(
            &tracker_id,
            &task_id,
            symphony_core::ExecutionMode::Supervised,
            now,
        )
        .expect("update mode on legacy task");
    drop(journal);
    drop(db);

    // Offline CLI replay against upgraded V2 row (`control_json` NULL) must succeed and preserve
    // the existing journal row (without resetting mode to default `auto` or bumping revision).
    let replayed_offline = run_cli_json(
        &state_dir,
        &[
            "task", "add", "--id", "K", "--title", "T", "--owner", "human", "--json",
        ],
    );
    assert_eq!(replayed_offline["replayed"], true);
    assert_eq!(replayed_offline["task"]["identifier"], "SYM-1");

    let show_offline = run_cli_json(&state_dir, &["task", "show", "SYM-1", "--json"]);
    assert_eq!(show_offline["journal"]["owner"], "human");
    assert_eq!(show_offline["journal"]["effective_mode"], "supervised");
    assert_eq!(show_offline["journal"]["journal_revision"], 2);

    // Online CLI replay via live service must also succeed and preserve the journal row.
    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "complete-review");
    let replayed_online = run_cli_json(
        &state_dir,
        &[
            "task", "add", "--id", "K", "--title", "T", "--owner", "human", "--json",
        ],
    );
    assert_eq!(replayed_online["replayed"], true);
    assert_eq!(replayed_online["task"]["identifier"], "SYM-1");

    let show_online = run_cli_json(&state_dir, &["task", "show", "SYM-1", "--json"]);
    assert_eq!(show_online["journal"]["owner"], "human");
    assert_eq!(show_online["journal"]["effective_mode"], "supervised");
    assert_eq!(show_online["journal"]["journal_revision"], 2);
    svc.stop_cleanly();
}

/// Decomposed subtasks are created with a setup hold that is released in the same transaction
/// that writes their Collaborate interaction state, online and offline.
#[test]
fn decompose_subtasks_stay_unclaimable_until_interaction_state_commits() {
    fn find_task<'a>(list: &'a Value, title: &str) -> &'a Value {
        list["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["task"]["title"] == title)
            .unwrap_or_else(|| panic!("task `{title}` missing from {list}"))
    }

    fn check(state_dir: &Path, tag: &str) {
        let parent = run_cli_json(
            state_dir,
            &["task", "add", "--title", &format!("Parent {tag}"), "--json"],
        );
        let parent_id = parent["task"]["identifier"].as_str().unwrap().to_owned();
        let held_key = format!("ws-dec-held-{tag}");
        let _holder = run_cli_json(
            state_dir,
            &[
                "task",
                "add",
                "--title",
                &format!("Holder {tag}"),
                "--owner",
                "human",
                "--workspace-key",
                &held_key,
                "--json",
            ],
        );
        let good_title = format!("Good part {tag}");
        let bad_title = format!("Blocked part {tag}");
        let out = run_cli(
            state_dir,
            &[
                "task",
                "decompose",
                &parent_id,
                "--subtask",
                &format!("{good_title}:agent:ws-dec-ok-{tag}"),
                "--subtask",
                &format!("{bad_title}:agent:{held_key}"),
                "--json",
            ],
        );
        assert!(
            !out.status.success(),
            "interaction init must fail on the workspace-key conflict"
        );

        let list = run_cli_json(state_dir, &["task", "list", "--json"]);
        // Successful subtask: interaction state and hold release committed together.
        let good = find_task(&list, &good_title);
        assert_eq!(good["journal"]["effective_mode"], "collaborate");
        assert_eq!(good["journal"]["owner"], "agent");
        assert_eq!(good["journal"]["parent_task_id"], parent["task"]["id"]);
        assert_eq!(
            good["journal"]["edit_workspace_key"],
            format!("ws-dec-ok-{tag}")
        );
        assert!(
            good["task"]["dispatchability"]["reason"]
                .as_str()
                .is_none_or(|r| !r.contains("setup pending")),
            "hold must be released with interaction init: {good}"
        );
        // Failed subtask: exists without interaction state, so it must stay unclaimable.
        let bad = find_task(&list, &bad_title);
        assert_eq!(bad["journal"], Value::Null);
        assert_eq!(bad["journal_state"], "Queued");
        assert_eq!(bad["task"]["dispatchability"]["status"], "ineligible");
        assert!(
            bad["task"]["dispatchability"]["reason"]
                .as_str()
                .unwrap()
                .contains("setup pending"),
            "{bad}"
        );
    }

    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = write_local_workflow(tmp.path());

    check(&state_dir, "offline");

    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "hold");
    check(&state_dir, "online");
    svc.stop_cleanly();
}
