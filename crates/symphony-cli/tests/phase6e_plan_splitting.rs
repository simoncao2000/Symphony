#![forbid(unsafe_code)]

mod support {
    pub mod local_workflow;
}

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{Value, json};
use symphony_core::{ProjectDb, TrackerState};
use symphony_trackers::{
    CreateTaskInput, LocalTracker, PlanSplitOwnership, TaskInteractionOptions,
};
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, UnixListener};

use crate::support::local_workflow::write_test_workflow;

fn symphony_bin() -> &'static str {
    env!("CARGO_BIN_EXE_symphony")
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
  email_env: TEST_JIRA_6E_EMAIL
  api_token_env: TEST_JIRA_6E_TOKEN
workspace:
  root: /tmp/symphony-6e-jira-worktrees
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
            .env("TEST_JIRA_6E_EMAIL", "bot@example.invalid")
            .env("TEST_JIRA_6E_TOKEN", "fake-jira-token-6e")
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
fn multi_section_plan_splits_with_preamble_chain_deps_options_and_human_output() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");

    // Seed an external prerequisite task for `--dep`.
    let prereq = run_cli_json(&state_dir, &["run", "External prerequisite", "--json"]);
    let prereq_id = prereq["task"]["id"].as_str().unwrap().to_owned();
    let prereq_ident = prereq["task"]["identifier"].as_str().unwrap().to_owned();

    let preamble = "# Auth Rollout\n\nShared context for every step.\n\n";
    let sec1 =
        "## Token parser\n\nParse and validate JWTs.\n\n### Edge cases\nReject expired tokens.\n\n";
    let sec2 = "## Middleware wiring\n\nAttach auth guard to API routes.\n\n";
    let sec3 = "## Integration tests\n\nAdd end-to-end auth coverage.\n";
    let plan_content = format!("{preamble}{sec1}{sec2}{sec3}");
    let plan_path = tmp.path().join("auth-rollout.md");
    fs::write(&plan_path, &plan_content).expect("write plan");

    let split_json = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--priority",
            "2",
            "--mode",
            "supervised",
            "--provider",
            "codex",
            "--category",
            "security",
            "--label",
            "auth",
            "--dep",
            &prereq_ident,
            "--json",
        ],
    );

    assert_eq!(split_json["service_running"], false);
    assert_eq!(split_json["split"], true);
    let subtasks = split_json["subtasks"].as_array().expect("subtasks array");
    assert_eq!(subtasks.len(), 3);

    // Check order, titles, verbatim preamble + section descriptions, options, and chain deps.
    let expected = [
        (1, "Token parser", format!("{preamble}{sec1}")),
        (2, "Middleware wiring", format!("{preamble}{sec2}")),
        (3, "Integration tests", format!("{preamble}{sec3}")),
    ];

    let mut prev_id = prereq_id.clone();
    for (item, (idx, title, desc)) in subtasks.iter().zip(expected.iter()) {
        assert_eq!(item["index"], *idx);
        assert_eq!(item["replayed"], false);
        assert_eq!(item["title"], *title);
        assert_eq!(item["task"]["title"], *title);
        assert_eq!(item["task"]["description"], *desc);
        assert_eq!(item["task"]["priority"], 2);
        assert_eq!(item["task"]["provider"], "codex");
        assert_eq!(item["task"]["category"], "security");
        assert_eq!(item["task"]["labels"], json!(["auth"]));
        assert_eq!(item["depends_on"], json!([prev_id]));
        assert_eq!(item["task"]["dependencies"][0]["id"], prev_id);

        // Interaction option `--mode supervised` applied to every subtask.
        let ident = item["identifier"].as_str().unwrap();
        let show = run_cli_json(&state_dir, &["task", "show", ident, "--json"]);
        assert_eq!(show["journal"]["effective_mode"], "supervised");

        prev_id = item["id"].as_str().unwrap().to_owned();
    }

    // Human output lists created subtask ids/identifiers in order with their dependency.
    let human_out = run_cli(&state_dir, &["run", "--plan", plan_path.to_str().unwrap()]);
    assert!(
        human_out.status.success(),
        "human run failed: {}",
        String::from_utf8_lossy(&human_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&human_out.stdout);
    assert!(
        stdout.contains("Split plan into 3 subtasks"),
        "expected split summary header, got: {stdout}"
    );
    assert!(
        stdout.contains("1. SYM-5") && stdout.contains("[depends on: none]"),
        "expected first subtask with no dependency, got: {stdout}"
    );
    assert!(
        stdout.contains("2. SYM-6") && stdout.contains("[depends on: SYM-5 (task-"),
        "expected second subtask depending on SYM-5, got: {stdout}"
    );
    assert!(
        stdout.contains("3. SYM-7") && stdout.contains("[depends on: SYM-6 (task-"),
        "expected third subtask depending on SYM-6, got: {stdout}"
    );
    assert!(
        stdout.contains("symphony start"),
        "expected offline guidance, got: {stdout}"
    );

    // Without `--id`, running twice created two independent sets (1 prereq + 3 + 3 = 7 tasks).
    let list = run_cli_json(&state_dir, &["task", "list", "--json"]);
    assert_eq!(list["tasks"].as_array().unwrap().len(), 7);
}

#[test]
fn single_section_zero_section_and_no_split_keep_single_task_behavior() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");

    // 1-section plan stays single task.
    let one_sec_path = tmp.path().join("single-section.md");
    let one_sec_content = "# Single Plan\n\nIntro.\n\n## Only Section\n\nDetails.\n";
    fs::write(&one_sec_path, one_sec_content).unwrap();
    let one_out = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            one_sec_path.to_str().unwrap(),
            "--id",
            "one-key",
            "--json",
        ],
    );
    assert!(
        one_out.get("subtasks").is_none(),
        "1-section plan must keep TaskAddView single-task JSON shape: {one_out}"
    );
    assert_eq!(one_out["task"]["title"], "Single Plan");
    assert_eq!(one_out["task"]["description"], one_sec_content);
    let show_one = run_cli_json(&state_dir, &["task", "show", "one-key", "--json"]);
    assert_eq!(show_one["task"]["id"], one_out["task"]["id"]);

    // Multi-section plan with `--no-split` forces a single task with full content & un-suffixed `--id`.
    let multi_path = tmp.path().join("multi-no-split.md");
    let multi_content = "# Whole Plan\n\n## Part A\nA body.\n\n## Part B\nB body.\n";
    fs::write(&multi_path, multi_content).unwrap();
    let no_split_out = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            multi_path.to_str().unwrap(),
            "--no-split",
            "--id",
            "whole-key",
            "--json",
        ],
    );
    assert!(
        no_split_out.get("subtasks").is_none(),
        "--no-split must keep single-task JSON shape: {no_split_out}"
    );
    assert_eq!(no_split_out["task"]["title"], "Whole Plan");
    assert_eq!(no_split_out["task"]["description"], multi_content);
    let show_whole = run_cli_json(&state_dir, &["task", "show", "whole-key", "--json"]);
    assert_eq!(show_whole["task"]["id"], no_split_out["task"]["id"]);

    let list = run_cli_json(&state_dir, &["task", "list", "--json"]);
    assert_eq!(list["tasks"].as_array().unwrap().len(), 2);
}

#[test]
fn fenced_and_indented_headings_are_not_treated_as_sections() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");

    // Plan whose only `## ` lines live inside backtick/tilde fences or 4-space/tab indents stays single.
    let only_fenced_path = tmp.path().join("only-fenced.md");
    let only_fenced_content = concat!(
        "# Fenced Plan\n\n",
        "```markdown\n",
        "## Fake Backtick 1\n",
        "## Fake Backtick 2\n",
        "```\n\n",
        "~~~~markdown\n",
        "```\n",
        "## Fake Tilde 1\n",
        "~~~\n",
        "## Fake Tilde 2\n",
        "~~~~\n\n",
        "    ## Four-space indented code\n",
        "\t## Tab-indented code\n",
        "### Subsection only\n",
        "##   \n",
    );
    fs::write(&only_fenced_path, only_fenced_content).unwrap();
    let single = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            only_fenced_path.to_str().unwrap(),
            "--json",
        ],
    );
    assert!(
        single.get("subtasks").is_none(),
        "fenced/indented/empty `## ` lines must not trigger split: {single}"
    );
    assert_eq!(single["task"]["title"], "Fenced Plan");
    assert_eq!(single["task"]["description"], only_fenced_content);

    // Multi-section plan with fenced `## ` inside section 1 splits ONLY on real `## ` headings
    // and keeps the fenced code block verbatim in section 1's description.
    let preamble = "# Mixed Fences\n\nPreamble.\n\n";
    let real1 = concat!(
        "## Real First\n\n",
        "````markdown\n",
        "```bash\n",
        "## Not a section inside 4-backtick fence\n",
        "```\n",
        "## Still inside 4-backtick fence\n",
        "````\n\n",
        "```markdown\n",
        "```rust\n",
        "## Not a section after info-string close attempt\n",
        "```\n\n",
    );
    let real2 = "   ## Real Second\n\nSecond body.\n";
    let mixed_path = tmp.path().join("mixed-fences.md");
    fs::write(&mixed_path, format!("{preamble}{real1}{real2}")).unwrap();

    let split = run_cli_json(
        &state_dir,
        &["run", "--plan", mixed_path.to_str().unwrap(), "--json"],
    );
    assert_eq!(split["split"], true);
    let subtasks = split["subtasks"].as_array().unwrap();
    assert_eq!(subtasks.len(), 2);
    assert_eq!(subtasks[0]["title"], "Real First");
    assert_eq!(
        subtasks[0]["task"]["description"],
        format!("{preamble}{real1}")
    );
    assert_eq!(subtasks[1]["title"], "Real Second");
    assert_eq!(
        subtasks[1]["task"]["description"],
        format!("{preamble}{real2}")
    );
    assert_eq!(subtasks[1]["depends_on"], json!([subtasks[0]["id"]]));
}

#[test]
fn keyed_replay_is_idempotent_and_detects_conflicts() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");

    let plan_path = tmp.path().join("replay-plan.md");
    let plan_v1 = "# Replay Plan\n\nIntro.\n\n## Step One\nDo 1.\n\n## Step Two\nDo 2.\n\n## Step Three\nDo 3.\n";
    fs::write(&plan_path, plan_v1).unwrap();

    let first = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--id",
            "plan-key",
            "--mode",
            "supervised",
            "--json",
        ],
    );
    let first_subtasks = first["subtasks"].as_array().unwrap();
    assert_eq!(first_subtasks.len(), 3);
    assert!(first_subtasks.iter().all(|s| s["replayed"] == false));

    // Derived keys `plan-key-1`, `plan-key-2`, `plan-key-3` resolve directly.
    for (idx, item) in first_subtasks.iter().enumerate() {
        let key = format!("plan-key-{}", idx + 1);
        let show = run_cli_json(&state_dir, &["task", "show", &key, "--json"]);
        assert_eq!(show["task"]["id"], item["id"]);
    }

    // Replaying the exact same command creates nothing new and returns the exact same IDs.
    let second = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--id",
            "plan-key",
            "--mode",
            "supervised",
            "--json",
        ],
    );
    let second_subtasks = second["subtasks"].as_array().unwrap();
    assert_eq!(second_subtasks.len(), 3);
    for (a, b) in first_subtasks.iter().zip(second_subtasks.iter()) {
        assert_eq!(b["replayed"], true);
        assert_eq!(b["id"], a["id"]);
        assert_eq!(b["identifier"], a["identifier"]);
        assert_eq!(b["depends_on"], a["depends_on"]);
    }

    let list = run_cli_json(&state_dir, &["task", "list", "--json"]);
    assert_eq!(list["tasks"].as_array().unwrap().len(), 3);

    // Modifying section 2 and replaying with the same `--id` fails with conflict and reports section 1.
    let plan_v2 = "# Replay Plan\n\nIntro.\n\n## Step One\nDo 1.\n\n## Step Two\nCHANGED.\n\n## Step Three\nDo 3.\n";
    fs::write(&plan_path, plan_v2).unwrap();
    let conflict = run_cli(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--id",
            "plan-key",
            "--mode",
            "supervised",
        ],
    );
    assert!(
        !conflict.status.success(),
        "conflicting keyed replay must fail"
    );
    let stderr = String::from_utf8_lossy(&conflict.stderr);
    assert!(
        stderr.to_lowercase().contains("conflict") || stderr.to_lowercase().contains("idempotency"),
        "expected idempotency conflict, got: {stderr}"
    );
    assert!(
        stderr.contains(first_subtasks[0]["identifier"].as_str().unwrap()),
        "expected already-created/replayed subtask 1 id in error, got: {stderr}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_failure_reports_created_ids_and_keyed_rerun_completes_chain() {
    #[derive(Debug, Deserialize)]
    #[serde(tag = "op", rename_all = "snake_case")]
    enum MockIpcRequest {
        PlanSplitPreflight {
            base_key: String,
            count: usize,
            plan_digest: String,
        },
        TaskAdd {
            input: Box<CreateTaskInput>,
            #[serde(default)]
            plan_split: Option<PlanSplitOwnership>,
        },
    }

    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&state_dir).expect("create state_dir");
    let db_path = state_dir.join("symphony.db");
    let db = ProjectDb::open(&db_path).expect("open db");
    let tracker = LocalTracker::new(db).expect("init tracker");

    let socket_path = state_dir.join("ctl.sock");
    let listener = UnixListener::bind(&socket_path).expect("bind mock ctl.sock");
    let call_count = Arc::new(AtomicUsize::new(0));
    let call_count_srv = Arc::clone(&call_count);

    // Mock service: accepts subtask 1 into the real SQLite DB, then injects a failure on subtask 2.
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let tracker = tracker.clone();
            let calls = Arc::clone(&call_count_srv);
            tokio::spawn(async move {
                let (reader, mut writer) = stream.into_split();
                let mut line = String::new();
                let mut buf = BufReader::new(reader);
                if buf.read_line(&mut line).await.unwrap_or(0) == 0 {
                    return;
                }
                let resp = match serde_json::from_str::<MockIpcRequest>(&line) {
                    Ok(MockIpcRequest::PlanSplitPreflight {
                        base_key,
                        count,
                        plan_digest,
                    }) => match tracker
                        .find_plan_split_conflict(&base_key, count, &plan_digest)
                        .await
                        .expect("preflight")
                    {
                        None => json!({ "status": "ok", "data": { "ok": true } }),
                        Some(conflict) => json!({
                            "status": "err",
                            "code": "idempotency_conflict",
                            "retryable": false,
                            "message": conflict.message,
                        }),
                    },
                    Ok(MockIpcRequest::TaskAdd { input, plan_split }) => {
                        let seq = calls.fetch_add(1, Ordering::SeqCst) + 1;
                        if seq == 1 {
                            let outcome = tracker
                                .add_task_with_split_options(
                                    *input,
                                    false,
                                    false,
                                    TaskInteractionOptions::default(),
                                    plan_split,
                                )
                                .await
                                .expect("add subtask 1");
                            json!({
                                "status": "ok",
                                "data": {
                                    "service_running": true,
                                    "replayed": outcome.replayed,
                                    "task": outcome.task,
                                }
                            })
                        } else {
                            json!({
                                "status": "err",
                                "code": "internal_error",
                                "retryable": true,
                                "message": "injected transient failure on subtask 2"
                            })
                        }
                    }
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

    let plan_path = tmp.path().join("partial.md");
    fs::write(
        &plan_path,
        "# Partial Plan\n\nShared.\n\n## Alpha\nA.\n\n## Beta\nB.\n\n## Gamma\nG.\n",
    )
    .unwrap();

    // First attempt fails on subtask 2 after creating subtask 1.
    let state_dir_1 = state_dir.clone();
    let plan_path_1 = plan_path.clone();
    let fail_out = tokio::task::spawn_blocking(move || {
        run_cli(
            &state_dir_1,
            &[
                "run",
                "--plan",
                plan_path_1.to_str().unwrap(),
                "--id",
                "batch",
            ],
        )
    })
    .await
    .expect("join first run");

    assert!(
        !fail_out.status.success(),
        "partial failure must exit non-zero; stdout={}",
        String::from_utf8_lossy(&fail_out.stdout)
    );
    let stderr = String::from_utf8_lossy(&fail_out.stderr);
    assert!(
        stderr.contains("2/3")
            && stderr.contains("injected transient failure")
            && stderr.contains("SYM-1")
            && stderr.contains("task-"),
        "partial failure stderr must report failed index, cause, and created subtask id: {stderr}"
    );

    // Tear down the failing mock socket so the keyed rerun runs against the real DB offline.
    server.abort();
    let _ = fs::remove_file(&socket_path);

    // Keyed rerun replays subtask 1 and creates subtasks 2 and 3.
    let state_dir_2 = state_dir.clone();
    let plan_path_2 = plan_path.clone();
    let recovered = tokio::task::spawn_blocking(move || {
        run_cli_json(
            &state_dir_2,
            &[
                "run",
                "--plan",
                plan_path_2.to_str().unwrap(),
                "--id",
                "batch",
                "--json",
            ],
        )
    })
    .await
    .expect("join rerun");

    let subtasks = recovered["subtasks"].as_array().unwrap();
    assert_eq!(subtasks.len(), 3);
    assert_eq!(subtasks[0]["identifier"], "SYM-1");
    assert_eq!(subtasks[0]["replayed"], true);
    assert_eq!(subtasks[1]["identifier"], "SYM-2");
    assert_eq!(subtasks[1]["replayed"], false);
    assert_eq!(subtasks[1]["depends_on"], json!([subtasks[0]["id"]]));
    assert_eq!(subtasks[2]["identifier"], "SYM-3");
    assert_eq!(subtasks[2]["replayed"], false);
    assert_eq!(subtasks[2]["depends_on"], json!([subtasks[1]["id"]]));

    // Exactly 3 tasks exist in the tracker DB (zero duplicate of SYM-1).
    let state_dir_3 = state_dir.clone();
    let list = tokio::task::spawn_blocking(move || {
        run_cli_json(&state_dir_3, &["task", "list", "--json"])
    })
    .await
    .expect("join task list");
    assert_eq!(list["tasks"].as_array().unwrap().len(), 3);
}

#[test]
fn review_drafts_all_subtasks_and_blocks_dispatch() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = write_test_workflow(tmp.path());

    let plan_path = tmp.path().join("draft-plan.md");
    fs::write(
        &plan_path,
        "# Draft Chain\n\n## First draft\nBody 1.\n\n## Second draft\nBody 2.\n",
    )
    .unwrap();

    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "complete-review");

    let created = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--review",
            "--mode",
            "supervised",
            "--json",
        ],
    );
    assert_eq!(created["service_running"], true);
    assert_eq!(created["split"], true);
    let subtasks = created["subtasks"].as_array().unwrap();
    assert_eq!(subtasks.len(), 2);

    for item in subtasks {
        assert_eq!(item["task"]["dispatchability"]["status"], "ineligible");
        assert!(
            item["task"]["dispatchability"]["reason"]
                .as_str()
                .unwrap()
                .contains("draft"),
            "every subtask must be held as draft: {item}"
        );
    }

    // Confirm neither draft subtask is dispatched by the live scheduler.
    thread::sleep(Duration::from_millis(250));
    for item in subtasks {
        let ident = item["identifier"].as_str().unwrap();
        let show = run_cli_json(&state_dir, &["task", "show", ident, "--json"]);
        assert_eq!(show["journal_state"], "Queued");
        assert_eq!(show["journal"]["effective_mode"], "supervised");
        assert_eq!(show["task"]["dispatchability"]["status"], "ineligible");
    }

    // Human output with `--review` marks every subtask `[draft]`.
    let human_draft = run_cli(
        &state_dir,
        &["run", "--plan", plan_path.to_str().unwrap(), "--review"],
    );
    assert!(human_draft.status.success());
    let stdout = String::from_utf8_lossy(&human_draft.stdout);
    assert!(
        stdout.matches("[draft]").count() == 2,
        "expected `[draft]` on both subtasks, got: {stdout}"
    );
    assert!(
        stdout.contains("task start"),
        "expected draft start guidance, got: {stdout}"
    );

    svc.stop_cleanly();
}

#[test]
fn supervised_plan_waits_for_each_review() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = write_test_workflow(tmp.path());

    let plan_path = tmp.path().join("ordered-chain.md");
    fs::write(
        &plan_path,
        "# Ordered Chain\n\n## Step 1\nFirst.\n\n## Step 2\nSecond.\n\n## Step 3\nThird.\n",
    )
    .unwrap();

    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "complete-review");

    let split = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--mode",
            "supervised",
            "--json",
        ],
    );
    let subtasks = split["subtasks"].as_array().unwrap();
    assert_eq!(subtasks.len(), 3);
    let id1 = subtasks[0]["identifier"].as_str().unwrap().to_owned();
    let id2 = subtasks[1]["identifier"].as_str().unwrap().to_owned();
    let id3 = subtasks[2]["identifier"].as_str().unwrap().to_owned();

    // Only subtask 1 dispatches and reaches HumanReview.
    let _hr1 = wait_for_journal_state(&state_dir, &id1, "HumanReview");
    thread::sleep(Duration::from_millis(250));

    let show2_before = run_cli_json(&state_dir, &["task", "show", &id2, "--json"]);
    assert_eq!(show2_before["journal_state"], "Queued");
    assert_eq!(
        show2_before["task"]["dispatchability"]["status"],
        "ineligible"
    );
    let show3_before = run_cli_json(&state_dir, &["task", "show", &id3, "--json"]);
    assert_eq!(show3_before["journal_state"], "Queued");
    assert_eq!(
        show3_before["task"]["dispatchability"]["status"],
        "ineligible"
    );

    // Mark subtask 1 Done -> subtask 2 dispatches, subtask 3 still waits on subtask 2.
    let done1 = run_cli_json(&state_dir, &["task", "done", &id1, "--json"]);
    assert_eq!(done1["task"]["state"], TrackerState::Done.to_string());

    let _hr2 = wait_for_journal_state(&state_dir, &id2, "HumanReview");
    thread::sleep(Duration::from_millis(250));

    let show3_mid = run_cli_json(&state_dir, &["task", "show", &id3, "--json"]);
    assert_eq!(show3_mid["journal_state"], "Queued");
    assert_eq!(show3_mid["task"]["dispatchability"]["status"], "ineligible");

    // Mark subtask 2 Done -> subtask 3 dispatches and reaches HumanReview.
    let done2 = run_cli_json(&state_dir, &["task", "done", &id2, "--json"]);
    assert_eq!(done2["task"]["state"], TrackerState::Done.to_string());

    let _hr3 = wait_for_journal_state(&state_dir, &id3, "HumanReview");
    let done3 = run_cli_json(&state_dir, &["task", "done", &id3, "--json"]);
    assert_eq!(done3["task"]["state"], TrackerState::Done.to_string());

    svc.stop_cleanly();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jira_refuses_multi_section_plan_online_and_offline() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");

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
    let plan_path = tmp.path().join("jira-split.md");
    fs::write(&plan_path, "# Jira Plan\n\n## One\nA.\n\n## Two\nB.\n").unwrap();

    // Online refusal under kind: jira.
    let mut svc = ServiceGuard::spawn_jira(tmp.path(), &state_dir, &workflow_path);
    let online_out = run_cli_in_dir(
        tmp.path(),
        &state_dir,
        &["run", "--plan", plan_path.to_str().unwrap()],
    );
    assert!(
        !online_out.status.success(),
        "online multi-section run --plan must fail under kind: jira"
    );
    let online_err = String::from_utf8_lossy(&online_out.stderr).to_lowercase();
    assert!(
        online_err.contains("local tracker") && online_err.contains("read-only"),
        "expected Jira local-tracker read-only refusal online, got: {online_err}"
    );
    svc.stop_cleanly();

    // Offline refusal under kind: jira.
    let offline_out = run_cli_in_dir(
        tmp.path(),
        &state_dir,
        &["run", "--plan", plan_path.to_str().unwrap()],
    );
    assert!(
        !offline_out.status.success(),
        "offline multi-section run --plan must fail under kind: jira"
    );
    let offline_err = String::from_utf8_lossy(&offline_out.stderr).to_lowercase();
    assert!(
        offline_err.contains("local tracker") && offline_err.contains("read-only"),
        "expected Jira local-tracker read-only refusal offline, got: {offline_err}"
    );

    server.abort();
}

#[test]
fn derived_key_replay_refuses_unrelated_standalone_task_with_matching_fields() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");

    let preamble = "# Collision Plan\n\nShared context.\n\n";
    let sec1 = "## First Step\n\nDo step one.\n\n";
    let sec2 = "## Second Step\n\nDo step two.\n";
    let plan_path = tmp.path().join("collision.md");
    fs::write(&plan_path, format!("{preamble}{sec1}{sec2}")).unwrap();

    // Seed a standalone task with derived key `collision-1` whose fields match subtask 1 verbatim.
    let standalone_desc = format!("{preamble}{sec1}");
    let standalone = run_cli_json(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "collision-1",
            "--title",
            "First Step",
            "--description",
            &standalone_desc,
            "--json",
        ],
    );
    let standalone_id = standalone["task"]["id"].as_str().unwrap().to_owned();

    // Offline `run --plan --id collision` must refuse to adopt `collision-1`.
    let out = run_cli(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--id",
            "collision",
        ],
    );
    assert!(
        !out.status.success(),
        "split replay must not adopt unrelated standalone task `collision-1`; stdout={}",
        String::from_utf8_lossy(&out.stdout)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        (stderr.to_lowercase().contains("idempotency")
            || stderr.to_lowercase().contains("conflict"))
            && stderr.contains("collision-1"),
        "expected IdempotencyConflict naming `collision-1`, got: {stderr}"
    );

    // No subtask 2 (or extra task) was created; standalone task remains intact.
    let list = run_cli_json(&state_dir, &["task", "list", "--json"]);
    let tasks = list["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0]["task"]["id"], standalone_id);

    // Also verify when `collision-2` is an unrelated standalone task: `collision-1` must NOT be
    // partially created before failing.
    let state_dir_2 = tmp.path().join("s2");
    let _standalone_2 = run_cli_json(
        &state_dir_2,
        &[
            "task",
            "add",
            "--id",
            "collision-2",
            "--title",
            "Unrelated",
            "--description",
            "Unrelated task",
            "--json",
        ],
    );
    let out_2 = run_cli(
        &state_dir_2,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--id",
            "collision",
        ],
    );
    assert!(
        !out_2.status.success(),
        "split must fail when derived key `collision-2` collides with a standalone task"
    );
    let stderr_2 = String::from_utf8_lossy(&out_2.stderr);
    assert!(
        (stderr_2.to_lowercase().contains("idempotency")
            || stderr_2.to_lowercase().contains("conflict"))
            && stderr_2.contains("collision-2"),
        "expected IdempotencyConflict naming `collision-2`, got: {stderr_2}"
    );
    let list_2 = run_cli_json(&state_dir_2, &["task", "list", "--json"]);
    assert_eq!(
        list_2["tasks"].as_array().unwrap().len(),
        1,
        "collision on `collision-2` must not partially create `collision-1`"
    );

    // Online check: same standalone collision fails over IPC without partial changes.
    let workflow_path = write_test_workflow(tmp.path());
    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "hold");
    let online_out = run_cli(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--id",
            "collision",
        ],
    );
    assert!(
        !online_out.status.success(),
        "online split replay must refuse unrelated standalone task `collision-1`"
    );
    let online_err = String::from_utf8_lossy(&online_out.stderr);
    assert!(
        (online_err.to_lowercase().contains("idempotency")
            || online_err.to_lowercase().contains("conflict"))
            && online_err.contains("collision-1"),
        "expected online IdempotencyConflict naming `collision-1`, got: {online_err}"
    );
    let list_online = run_cli_json(&state_dir, &["task", "list", "--json"]);
    assert_eq!(list_online["tasks"].as_array().unwrap().len(), 1);
    svc.stop_cleanly();
}

#[test]
fn edited_plan_replay_with_changed_section_count_fails_without_partial_changes() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");

    let plan_path = tmp.path().join("edited-plan.md");
    let plan_3 = concat!(
        "# Edited Plan\n\nIntro.\n\n",
        "## Section 1\nBody 1.\n\n",
        "## Section 2\nBody 2.\n\n",
        "## Section 3\nBody 3.\n",
    );
    fs::write(&plan_path, plan_3).unwrap();

    let created = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--id",
            "edit-key",
            "--json",
        ],
    );
    assert_eq!(created["subtasks"].as_array().unwrap().len(), 3);

    // Replay the same `--id` after removing section 3 (keeping sections 1 and 2 byte-identical):
    // must fail non-zero with a clear message instead of exiting 0 and leaving `edit-key-3` queued.
    let plan_2 = concat!(
        "# Edited Plan\n\nIntro.\n\n",
        "## Section 1\nBody 1.\n\n",
        "## Section 2\nBody 2.\n\n",
    );
    fs::write(&plan_path, plan_2).unwrap();

    let shrink_out = run_cli(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--id",
            "edit-key",
        ],
    );
    assert!(
        !shrink_out.status.success(),
        "replaying a 3-section plan as 2 sections must fail non-zero; stdout={}",
        String::from_utf8_lossy(&shrink_out.stdout)
    );
    let shrink_err = String::from_utf8_lossy(&shrink_out.stderr);
    assert!(
        shrink_err.contains("edit-key")
            && shrink_err.contains('3')
            && shrink_err.contains('2')
            && (shrink_err.to_lowercase().contains("conflict")
                || shrink_err.to_lowercase().contains("plan")),
        "expected clear edited-plan mismatch error naming key and counts, got: {shrink_err}"
    );

    // Original 3 tasks remain untouched.
    let list = run_cli_json(&state_dir, &["task", "list", "--json"]);
    assert_eq!(list["tasks"].as_array().unwrap().len(), 3);

    // Expanding from 3 sections to 4 sections (keeping sections 1..=3 byte-identical) must also
    // fail BEFORE creating `edit-key-4`.
    let plan_3_exact = concat!(
        "# Edited Plan\n\nIntro.\n\n",
        "## Section 1\nBody 1.\n\n",
        "## Section 2\nBody 2.\n\n",
        "## Section 3\nBody 3.\n\n",
    );
    let state_dir_grow = tmp.path().join("sg");
    let grow_plan_path = tmp.path().join("grow-plan.md");
    fs::write(&grow_plan_path, plan_3_exact).unwrap();
    let created_grow = run_cli_json(
        &state_dir_grow,
        &[
            "run",
            "--plan",
            grow_plan_path.to_str().unwrap(),
            "--id",
            "grow-key",
            "--json",
        ],
    );
    assert_eq!(created_grow["subtasks"].as_array().unwrap().len(), 3);

    let plan_4 = concat!(
        "# Edited Plan\n\nIntro.\n\n",
        "## Section 1\nBody 1.\n\n",
        "## Section 2\nBody 2.\n\n",
        "## Section 3\nBody 3.\n\n",
        "## Section 4\nBody 4.\n",
    );
    fs::write(&grow_plan_path, plan_4).unwrap();
    let grow_out = run_cli(
        &state_dir_grow,
        &[
            "run",
            "--plan",
            grow_plan_path.to_str().unwrap(),
            "--id",
            "grow-key",
        ],
    );
    assert!(
        !grow_out.status.success(),
        "replaying a 3-section plan as 4 sections must fail non-zero; stdout={}",
        String::from_utf8_lossy(&grow_out.stdout)
    );
    let list_after_grow = run_cli_json(&state_dir_grow, &["task", "list", "--json"]);
    assert_eq!(
        list_after_grow["tasks"].as_array().unwrap().len(),
        3,
        "edited 4-section replay must not create `grow-key-4`"
    );

    // Online check: 3 -> 2 edited replay also fails cleanly over IPC.
    let workflow_path = write_test_workflow(tmp.path());
    let mut svc = ServiceGuard::spawn(&state_dir, &workflow_path, "hold");
    fs::write(&plan_path, plan_2).unwrap();
    let online_shrink = run_cli(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--id",
            "edit-key",
        ],
    );
    assert!(
        !online_shrink.status.success(),
        "online 3 -> 2 edited plan replay must fail non-zero"
    );
    // Identical 3-section replay still succeeds online.
    fs::write(&plan_path, plan_3).unwrap();
    let online_same = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            plan_path.to_str().unwrap(),
            "--id",
            "edit-key",
            "--json",
        ],
    );
    let replayed = online_same["subtasks"].as_array().unwrap();
    assert_eq!(replayed.len(), 3);
    assert!(replayed.iter().all(|item| item["replayed"] == true));
    svc.stop_cleanly();
}

#[test]
fn html_comment_headings_are_skipped_and_descriptions_stay_verbatim() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");

    // Plan whose only `## ` lines are inside single-line or multi-line HTML comments stays single,
    // and `# ` inside an HTML comment is ignored for title extraction.
    let only_commented_path = tmp.path().join("only-commented.md");
    let only_commented_content = concat!(
        "<!--\n",
        "# Ignored Comment Title\n",
        "## Commented Heading 1\n",
        "## Commented Heading 2\n",
        "-->\n\n",
        "# Real Comment Plan\n\n",
        "<!-- ## Single Line Comment Heading -->\n",
        "   <!--\n",
        "## Indented Open Comment Heading\n",
        "    -->\n",
        "Body text.\n",
    );
    fs::write(&only_commented_path, only_commented_content).unwrap();
    let single = run_cli_json(
        &state_dir,
        &[
            "run",
            "--plan",
            only_commented_path.to_str().unwrap(),
            "--json",
        ],
    );
    assert!(
        single.get("subtasks").is_none(),
        "HTML-commented `## ` lines must not trigger split: {single}"
    );
    assert_eq!(single["task"]["title"], "Real Comment Plan");
    assert_eq!(single["task"]["description"], only_commented_content);

    // Multi-section plan with HTML comments containing `## `, code fences containing `<!--`,
    // HTML comments containing ``` fences, and inline prose mentioning `<!--` splits ONLY on real
    // `## ` headings while keeping descriptions verbatim.
    let preamble = "# Real Multi Plan\n\n<!--\n## Preamble Comment\n-->\n\n";
    let sec1 = concat!(
        "## Real Alpha\n\n",
        "<!--\n",
        "## Commented Out Subtask\n",
        "```\n",
        "-->\n\n",
        "<!-- ## Inline Single-Line Comment -->\n\n",
        "```html\n",
        "<!-- unclosed inside code fence\n",
        "```\n\n",
        "Mention `<!--` in prose without opening a comment.\n\n",
    );
    let sec2 = "## Real Beta\n\nFinal body.\n";
    let mixed_path = tmp.path().join("mixed-comments.md");
    fs::write(&mixed_path, format!("{preamble}{sec1}{sec2}")).unwrap();

    let split = run_cli_json(
        &state_dir,
        &["run", "--plan", mixed_path.to_str().unwrap(), "--json"],
    );
    assert_eq!(split["split"], true);
    let subtasks = split["subtasks"].as_array().unwrap();
    assert_eq!(subtasks.len(), 2);
    assert_eq!(subtasks[0]["title"], "Real Alpha");
    assert_eq!(
        subtasks[0]["task"]["description"],
        format!("{preamble}{sec1}")
    );
    assert_eq!(subtasks[1]["title"], "Real Beta");
    assert_eq!(
        subtasks[1]["task"]["description"],
        format!("{preamble}{sec2}")
    );
    assert_eq!(subtasks[1]["depends_on"], json!([subtasks[0]["id"]]));
}
