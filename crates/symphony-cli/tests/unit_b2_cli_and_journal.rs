use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use chrono::Utc;
use symphony_core::{Journal, JournalState, ProjectDb, SeedJournalTask, TaskId, TrackerId};
use symphony_trackers::{LOCAL_TRACKER_ID, LocalTracker};
use tempfile::tempdir;

fn symphony_bin() -> &'static str {
    env!("CARGO_BIN_EXE_symphony")
}

fn write_test_workflow(dir: &Path) -> PathBuf {
    let wf_path = dir.join("WORKFLOW.md");
    let content = r#"---
tracker:
  kind: local
  required_labels: []
workspace:
  root: /tmp/symphony-b2-worktrees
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
    fs::write(&wf_path, content).expect("write workflow");
    wf_path
}

fn run_cli(state_dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(symphony_bin())
        .arg("--state-dir")
        .arg(state_dir)
        .args(args)
        .output()
        .expect("execute symphony cli")
}

fn spawn_service(state_dir: &Path, workflow_path: &Path, worker_mode: &str) -> Child {
    Command::new(symphony_bin())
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
        .expect("spawn symphony start")
}

fn wait_for_service_ready(state_dir: &Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let out = run_cli(state_dir, &["status", "--json"]);
        if out.status.success()
            && let Ok(val) = serde_json::from_slice::<serde_json::Value>(&out.stdout)
            && val["service_running"] == true
        {
            return;
        }
        thread::sleep(Duration::from_millis(30));
    }
    panic!("symphony service did not become ready within 10s");
}

#[test]
fn b2_concurrent_clients_dual_starts_idempotency_stale_revisions_and_restart_survival() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = write_test_workflow(tmp.path());

    // 1. Offline reads clearly label the last committed snapshot.
    let offline_status = run_cli(&state_dir, &["status", "--json"]);
    assert!(
        offline_status.status.success(),
        "offline status stderr: {}",
        String::from_utf8_lossy(&offline_status.stderr)
    );
    let st_json: serde_json::Value = serde_json::from_slice(&offline_status.stdout).unwrap();
    assert_eq!(st_json["service_running"], false);
    assert_eq!(st_json["snapshot_mode"], "offline_last_committed_snapshot");

    // 2. Offline keyed add + identical replay + conflicting replay + unkeyed distinct adds.
    let add1 = run_cli(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "key-offline-1",
            "--title",
            "Offline keyed task",
            "--priority",
            "2",
            "--json",
        ],
    );
    assert!(
        add1.status.success(),
        "offline add1 stderr: {}",
        String::from_utf8_lossy(&add1.stderr)
    );
    let add1_json: serde_json::Value = serde_json::from_slice(&add1.stdout).unwrap();
    assert_eq!(add1_json["service_running"], false);
    assert_eq!(add1_json["replayed"], false);
    let offline_task_id = add1_json["task"]["id"].as_str().unwrap().to_owned();

    let replay_offline = run_cli(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "key-offline-1",
            "--title",
            "Offline keyed task",
            "--priority",
            "2",
            "--json",
        ],
    );
    assert!(replay_offline.status.success());
    let replay_json: serde_json::Value = serde_json::from_slice(&replay_offline.stdout).unwrap();
    assert_eq!(replay_json["replayed"], true);
    assert_eq!(replay_json["task"]["id"].as_str().unwrap(), offline_task_id);

    let conflict_offline = run_cli(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "key-offline-1",
            "--title",
            "Conflicting title",
            "--priority",
            "2",
            "--json",
        ],
    );
    assert!(
        !conflict_offline.status.success(),
        "conflicting offline keyed add must fail"
    );
    assert!(
        String::from_utf8_lossy(&conflict_offline.stderr)
            .to_lowercase()
            .contains("conflict")
    );

    // 3. Race an offline add with `start`:
    //    Either the add succeeds (before lock or via socket) or fails with a retryable service error,
    //    and replaying the same `--id key-race` afterwards succeeds cleanly with no duplicates.
    let sd_race = state_dir.clone();
    let race_thread = thread::spawn(move || {
        run_cli(
            &sd_race,
            &[
                "task",
                "add",
                "--id",
                "key-race",
                "--title",
                "Raced task",
                "--priority",
                "3",
                "--json",
            ],
        )
    });
    let mut service1 = spawn_service(&state_dir, &workflow_path, "hold");
    let race_out = race_thread.join().expect("race thread");
    if !race_out.status.success() {
        let stderr = String::from_utf8_lossy(&race_out.stderr).to_lowercase();
        assert!(
            stderr.contains("retryable service error"),
            "failed raced add must return retryable service error, got: {stderr}"
        );
    }

    // If the offline add briefly won `project.lock` before `start`, `start` exits cleanly
    // with a project lock error and zero workers launched; start the service now that the
    // offline mutation finished.
    thread::sleep(Duration::from_millis(50));
    if let Ok(Some(status)) = service1.try_wait() {
        assert!(
            !status.success(),
            "service1 exited unexpectedly with success during offline-add race"
        );
        let out = service1.wait_with_output().expect("read service1 output");
        let stderr = String::from_utf8_lossy(&out.stderr).to_lowercase();
        assert!(
            stderr.contains("project lock"),
            "service1 exited during offline-add race for unexpected reason: {stderr}"
        );
        assert!(
            race_out.status.success(),
            "if service1 lost the lock race, offline add must have succeeded"
        );
        service1 = spawn_service(&state_dir, &workflow_path, "hold");
    }

    wait_for_service_ready(&state_dir);

    // Replaying `key-race` online guarantees the task exists exactly once!
    let ensure_race = run_cli(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "key-race",
            "--title",
            "Raced task",
            "--priority",
            "3",
            "--json",
        ],
    );
    assert!(
        ensure_race.status.success(),
        "replay key-race online stderr: {}",
        String::from_utf8_lossy(&ensure_race.stderr)
    );

    // 4. Second `start` attempt against the same project MUST fail immediately on the lock
    //    and launch ZERO workers.
    let service2 = spawn_service(&state_dir, &workflow_path, "hold");
    let s2_out = service2.wait_with_output().expect("wait service2");
    assert!(
        !s2_out.status.success(),
        "competing second service must exit non-zero"
    );
    let s2_stderr = String::from_utf8_lossy(&s2_out.stderr).to_lowercase();
    assert!(
        s2_stderr.contains("project lock"),
        "losing service must report project lock error, got: {s2_stderr}"
    );

    // 5. Two concurrent CLI clients mutating tasks online against the running service.
    let sd_c1 = state_dir.clone();
    let sd_c2 = state_dir.clone();
    let c1 = thread::spawn(move || {
        let mut ids = Vec::new();
        for i in 0..4 {
            let key = format!("c1-key-{i}");
            let title = format!("Client 1 task {i}");
            let out = run_cli(
                &sd_c1,
                &[
                    "task",
                    "add",
                    "--id",
                    &key,
                    "--title",
                    &title,
                    "--priority",
                    "2",
                    "--json",
                ],
            );
            assert!(
                out.status.success(),
                "c1 add {i} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let val: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            ids.push(val["task"]["id"].as_str().unwrap().to_owned());
        }
        // Online identical replay + conflicting replay.
        let replay = run_cli(
            &sd_c1,
            &[
                "task",
                "add",
                "--id",
                "c1-key-0",
                "--title",
                "Client 1 task 0",
                "--priority",
                "2",
                "--json",
            ],
        );
        assert!(replay.status.success());
        let replay_val: serde_json::Value = serde_json::from_slice(&replay.stdout).unwrap();
        assert_eq!(replay_val["replayed"], true);
        assert_eq!(replay_val["task"]["id"].as_str().unwrap(), ids[0]);

        let conflict = run_cli(
            &sd_c1,
            &[
                "task",
                "add",
                "--id",
                "c1-key-0",
                "--title",
                "Mutated conflict",
                "--priority",
                "2",
                "--json",
            ],
        );
        assert!(!conflict.status.success());
        ids
    });

    let c2 = thread::spawn(move || {
        let mut ids = Vec::new();
        for i in 0..4 {
            let key = format!("c2-key-{i}");
            let title = format!("Client 2 task {i}");
            let out = run_cli(
                &sd_c2,
                &[
                    "task",
                    "add",
                    "--id",
                    &key,
                    "--title",
                    &title,
                    "--priority",
                    "4",
                    "--json",
                ],
            );
            assert!(
                out.status.success(),
                "c2 add {i} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let val: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            ids.push(val["task"]["id"].as_str().unwrap().to_owned());
        }
        ids
    });

    let c1_ids = c1.join().expect("c1 join");
    let c2_ids = c2.join().expect("c2 join");

    // 6. Send stale revision on `task priority` -> rejected; valid revision succeeds;
    //    replaying old revision after bump -> rejected!
    let show_before = run_cli(&state_dir, &["task", "show", &c2_ids[0], "--json"]);
    assert!(show_before.status.success());
    let show_val: serde_json::Value = serde_json::from_slice(&show_before.stdout).unwrap();
    let rev1 = show_val["task"]["revision"].as_u64().unwrap();

    let stale_prio = run_cli(
        &state_dir,
        &[
            "task",
            "priority",
            &c2_ids[0],
            "1",
            "--expected-revision",
            "999",
            "--json",
        ],
    );
    assert!(!stale_prio.status.success(), "stale revision must fail");
    assert!(
        String::from_utf8_lossy(&stale_prio.stderr)
            .to_lowercase()
            .contains("stale_revision")
    );

    let ok_prio = run_cli(
        &state_dir,
        &[
            "task",
            "priority",
            &c2_ids[0],
            "1",
            "--expected-revision",
            &rev1.to_string(),
            "--json",
        ],
    );
    assert!(
        ok_prio.status.success(),
        "valid priority update stderr: {}",
        String::from_utf8_lossy(&ok_prio.stderr)
    );

    let replay_stale_prio = run_cli(
        &state_dir,
        &[
            "task",
            "priority",
            &c2_ids[0],
            "2",
            "--expected-revision",
            &rev1.to_string(),
            "--json",
        ],
    );
    assert!(
        !replay_stale_prio.status.success(),
        "replaying old revision after update must fail"
    );

    // 7. Verify SQLite invariant: at most 1 active generation per task across the whole DB!
    {
        let db = ProjectDb::open_read_only(state_dir.join("symphony.db")).unwrap();
        let active_dupes: i64 = db
            .interact_blocking(|conn| -> Result<i64, symphony_core::DbError> {
                let count: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM (
                        SELECT tracker_id, task_id FROM journal_generations
                        WHERE active = 1
                        GROUP BY tracker_id, task_id
                        HAVING COUNT(*) > 1
                    )",
                    [],
                    |r| r.get(0),
                )?;
                Ok(count)
            })
            .unwrap();
        assert_eq!(active_dupes, 0, "at most one active generation per task");
    }

    // 8. Stop service gracefully and restart; verify ALL acknowledged mutations survive!
    let stop_out = run_cli(&state_dir, &["stop", "--json"]);
    assert!(
        stop_out.status.success(),
        "stop stderr: {}",
        String::from_utf8_lossy(&stop_out.stderr)
    );
    let s1_status = service1.wait().expect("wait service1 exit");
    assert!(s1_status.success(), "service1 must exit cleanly on stop");

    // Verify offline task list shows all 10 acknowledged tasks (key-offline-1 + key-race + 4 c1 + 4 c2).
    let list_offline = run_cli(&state_dir, &["task", "list", "--json"]);
    assert!(list_offline.status.success());
    let list_val: serde_json::Value = serde_json::from_slice(&list_offline.stdout).unwrap();
    assert_eq!(list_val["service_running"], false);
    assert_eq!(list_val["snapshot_mode"], "offline_last_committed_snapshot");
    assert_eq!(list_val["tasks"].as_array().unwrap().len(), 10);

    // Also verify offline `task done` refuses unverified tasks and accepts a verified HumanReview task!
    let bad_done = run_cli(&state_dir, &["task", "done", &c1_ids[0], "--json"]);
    assert!(
        !bad_done.status.success(),
        "offline done must refuse task not in verified HumanReview"
    );

    {
        let db = ProjectDb::open(state_dir.join("symphony.db")).unwrap();
        let journal = Journal::new(db.clone()).unwrap();
        let _tracker = LocalTracker::new(db).unwrap();
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            journal
                .seed_task_record(SeedJournalTask {
                    tracker_id: TrackerId::new(LOCAL_TRACKER_ID).unwrap(),
                    task_id: TaskId::new(&c1_ids[1]).unwrap(),
                    state: JournalState::HumanReview,
                    current_generation: 1,
                    claimed_generation: None,
                    failure_count: 0,
                    task_turns_used: 1,
                    retry_due_at: None,
                    block_reason: None,
                    fenced: false,
                    verified_content_digest: Some("verified-sha256".to_owned()),
                    evidence_path: None,
                    worktree_path: None,
                    base_commit: None,
                    now: Utc::now(),
                })
                .await
                .unwrap();
        });
    }
    let ok_done = run_cli(&state_dir, &["task", "done", &c1_ids[1], "--json"]);
    assert!(
        ok_done.status.success(),
        "offline done of verified HumanReview task failed: {}",
        String::from_utf8_lossy(&ok_done.stderr)
    );
    let done_val: serde_json::Value = serde_json::from_slice(&ok_done.stdout).unwrap();
    assert_eq!(done_val["task"]["state"], "Done");
    assert_eq!(done_val["journal_state"], "Done");

    // Restart service #3 and confirm all mutations (including reprioritized c2_ids[0] and Done c1_ids[1]) survived!
    let mut service3 = spawn_service(&state_dir, &workflow_path, "hold");
    wait_for_service_ready(&state_dir);

    let show_after_restart = run_cli(&state_dir, &["task", "show", &c2_ids[0], "--json"]);
    assert!(show_after_restart.status.success());
    let after_val: serde_json::Value = serde_json::from_slice(&show_after_restart.stdout).unwrap();
    assert_eq!(after_val["service_running"], true);
    assert_eq!(after_val["task"]["priority"], 1);

    let show_done_after = run_cli(&state_dir, &["task", "show", &c1_ids[1], "--json"]);
    assert!(show_done_after.status.success());
    let done_after_val: serde_json::Value =
        serde_json::from_slice(&show_done_after.stdout).unwrap();
    assert_eq!(done_after_val["task"]["state"], "Done");

    let stop3 = run_cli(&state_dir, &["stop", "--json"]);
    assert!(stop3.status.success());
    assert!(service3.wait().unwrap().success());
}

#[test]
fn b2_cli_controls_budget_replay_protection_logs_and_lock_held_retryable_error() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let workflow_path = write_test_workflow(tmp.path());

    // 1. Lock held while control socket is unavailable -> retryable service error!
    fs::create_dir_all(&state_dir).unwrap();
    let lock_path = state_dir.join("project.lock");
    let lock_file = fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .unwrap();
    lock_file.try_lock().expect("hold project lock");

    let blocked_add = run_cli(
        &state_dir,
        &["task", "add", "--title", "Should get retryable error"],
    );
    assert!(!blocked_add.status.success());
    assert!(
        String::from_utf8_lossy(&blocked_add.stderr)
            .to_lowercase()
            .contains("retryable service error"),
        "lock held without socket must return retryable service error"
    );
    drop(lock_file);

    // 2. Start live service, exercise cancel, BudgetExhausted revision-protected retry, verify, logs.
    let mut service = spawn_service(&state_dir, &workflow_path, "hold");
    wait_for_service_ready(&state_dir);

    let add_out = run_cli(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "cancel-me",
            "--title",
            "Task to cancel",
            "--json",
        ],
    );
    assert!(add_out.status.success());
    let add_val: serde_json::Value = serde_json::from_slice(&add_out.stdout).unwrap();
    let task_id = add_val["task"]["id"].as_str().unwrap().to_owned();

    let cancel_out = run_cli(&state_dir, &["task", "cancel", &task_id, "--json"]);
    assert!(
        cancel_out.status.success(),
        "cancel stderr: {}",
        String::from_utf8_lossy(&cancel_out.stderr)
    );

    // Wait briefly for teardown to finalize Canceled, then inspect logs.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let show = run_cli(&state_dir, &["task", "show", &task_id, "--json"]);
        let v: serde_json::Value = serde_json::from_slice(&show.stdout).unwrap();
        if v["journal_state"] == "Canceled" && v["task"]["state"] == "Canceled" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "task did not finalize Canceled: {v}"
        );
        thread::sleep(Duration::from_millis(20));
    }

    let logs_out = run_cli(&state_dir, &["logs", &task_id, "--json"]);
    assert!(logs_out.status.success());
    let logs_val: serde_json::Value = serde_json::from_slice(&logs_out.stdout).unwrap();
    assert!(!logs_val["events"].as_array().unwrap().is_empty());

    // Stop service, seed a BudgetExhausted task and a HumanReview task, restart, test retry & verify!
    let stop1 = run_cli(&state_dir, &["stop", "--json"]);
    assert!(stop1.status.success());
    assert!(service.wait().unwrap().success());

    let budget_add = run_cli(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "budget-task",
            "--title",
            "Budget exhausted fixture",
            "--json",
        ],
    );
    let budget_val: serde_json::Value = serde_json::from_slice(&budget_add.stdout).unwrap();
    let budget_id = budget_val["task"]["id"].as_str().unwrap().to_owned();
    let budget_rev = budget_val["task"]["revision"].as_u64().unwrap();

    let review_add = run_cli(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "review-task",
            "--title",
            "HumanReview fixture",
            "--json",
        ],
    );
    let review_val: serde_json::Value = serde_json::from_slice(&review_add.stdout).unwrap();
    let review_id = review_val["task"]["id"].as_str().unwrap().to_owned();

    {
        let db = ProjectDb::open(state_dir.join("symphony.db")).unwrap();
        let journal = Journal::new(db).unwrap();
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            journal
                .seed_task_record(SeedJournalTask {
                    tracker_id: TrackerId::new(LOCAL_TRACKER_ID).unwrap(),
                    task_id: TaskId::new(&budget_id).unwrap(),
                    state: JournalState::BudgetExhausted,
                    current_generation: 1,
                    claimed_generation: None,
                    failure_count: 0,
                    task_turns_used: 8,
                    retry_due_at: None,
                    block_reason: Some("turns exhausted".to_owned()),
                    fenced: false,
                    verified_content_digest: None,
                    evidence_path: None,
                    worktree_path: None,
                    base_commit: None,
                    now: Utc::now(),
                })
                .await
                .unwrap();
            journal
                .seed_task_record(SeedJournalTask {
                    tracker_id: TrackerId::new(LOCAL_TRACKER_ID).unwrap(),
                    task_id: TaskId::new(&review_id).unwrap(),
                    state: JournalState::HumanReview,
                    current_generation: 1,
                    claimed_generation: None,
                    failure_count: 0,
                    task_turns_used: 1,
                    retry_due_at: None,
                    block_reason: None,
                    fenced: false,
                    verified_content_digest: Some("sha-review".to_owned()),
                    evidence_path: None,
                    worktree_path: None,
                    base_commit: None,
                    now: Utc::now(),
                })
                .await
                .unwrap();
        });
    }

    let mut service2 = spawn_service(&state_dir, &workflow_path, "hold");
    wait_for_service_ready(&state_dir);

    // Budget extension succeeds once at expected revision; replaying the exact same extension MUST fail!
    let ext1 = run_cli(
        &state_dir,
        &[
            "task",
            "retry",
            &budget_id,
            "--add-turns",
            "4",
            "--expected-revision",
            &budget_rev.to_string(),
            "--json",
        ],
    );
    assert!(
        ext1.status.success(),
        "budget extension stderr: {}",
        String::from_utf8_lossy(&ext1.stderr)
    );
    let ext_replay = run_cli(
        &state_dir,
        &[
            "task",
            "retry",
            &budget_id,
            "--add-turns",
            "4",
            "--expected-revision",
            &budget_rev.to_string(),
            "--json",
        ],
    );
    assert!(
        !ext_replay.status.success(),
        "replaying budget extension against old revision must fail"
    );

    // Explicit `task verify` on HumanReview transitions to Verifying without starting Codex.
    let verify_out = run_cli(&state_dir, &["task", "verify", &review_id, "--json"]);
    assert!(
        verify_out.status.success(),
        "verify stderr: {}",
        String::from_utf8_lossy(&verify_out.stderr)
    );
    let verify_val: serde_json::Value = serde_json::from_slice(&verify_out.stdout).unwrap();
    assert_eq!(verify_val["journal_state"], "Verifying");

    let stop2 = run_cli(&state_dir, &["stop", "--json"]);
    assert!(stop2.status.success());
    assert!(service2.wait().unwrap().success());
}

#[test]
fn b2_git_common_dir_resolves_same_project_identity_across_worktrees() {
    let tmp = tempdir().expect("tempdir");
    let main_repo = tmp.path().join("repo");
    let linked_wt = tmp.path().join("linked-wt");
    // Use a short directory under /tmp for XDG_STATE_HOME so macOS's 104-byte Unix
    // socket `sun_path` limit is not exceeded by `/var/folders/...` tempdir prefixes.
    let xdg_tmp = tempfile::tempdir_in("/tmp").expect("short tempdir in /tmp");
    let xdg_state = xdg_tmp.path().join("s");
    fs::create_dir_all(&main_repo).unwrap();
    fs::create_dir_all(&xdg_state).unwrap();

    let git = |cwd: &Path, args: &[&str]| {
        let out = Command::new("git")
            .current_dir(cwd)
            .args([
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "core.fsmonitor=false",
            ])
            .args(args)
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };

    git(&main_repo, &["init", "-b", "main"]);
    git(&main_repo, &["config", "user.email", "test@example.com"]);
    git(&main_repo, &["config", "user.name", "Symphony Test"]);
    fs::write(main_repo.join("README.md"), "hello\n").unwrap();
    git(&main_repo, &["add", "README.md"]);
    git(&main_repo, &["commit", "-m", "initial"]);
    git(
        &main_repo,
        &[
            "worktree",
            "add",
            "--detach",
            linked_wt.to_str().unwrap(),
            "HEAD",
        ],
    );

    let workflow_path = write_test_workflow(tmp.path());

    // Start service from main checkout (using XDG_STATE_HOME so it resolves via Git common dir).
    let mut main_svc = Command::new(symphony_bin())
        .current_dir(&main_repo)
        .env("XDG_STATE_HOME", &xdg_state)
        .env_remove("SYMPHONY_STATE_DIR")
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
        .expect("spawn main service");

    // Wait until status from the LINKED WORKTREE sees the live service!
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let st = Command::new(symphony_bin())
            .current_dir(&linked_wt)
            .env("XDG_STATE_HOME", &xdg_state)
            .env_remove("SYMPHONY_STATE_DIR")
            .args(["status", "--json"])
            .output()
            .unwrap();
        if st.status.success()
            && let Ok(v) = serde_json::from_slice::<serde_json::Value>(&st.stdout)
            && v["service_running"] == true
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "linked worktree did not see main service"
        );
        thread::sleep(Duration::from_millis(30));
    }

    // Starting a competing service from the LINKED WORKTREE must fail on the shared project lock!
    let competing = Command::new(symphony_bin())
        .current_dir(&linked_wt)
        .env("XDG_STATE_HOME", &xdg_state)
        .env_remove("SYMPHONY_STATE_DIR")
        .args([
            "start",
            "--workflow",
            workflow_path.to_str().unwrap(),
            "--test-worker",
            "hold",
        ])
        .output()
        .unwrap();
    assert!(
        !competing.status.success(),
        "alternate worktree must not start competing scheduler"
    );
    assert!(
        String::from_utf8_lossy(&competing.stderr)
            .to_lowercase()
            .contains("project lock")
    );

    // Stop from linked worktree cleanly stops the main service!
    let stop = Command::new(symphony_bin())
        .current_dir(&linked_wt)
        .env("XDG_STATE_HOME", &xdg_state)
        .env_remove("SYMPHONY_STATE_DIR")
        .args(["stop", "--json"])
        .output()
        .unwrap();
    assert!(stop.status.success());
    assert!(main_svc.wait().unwrap().success());
}
