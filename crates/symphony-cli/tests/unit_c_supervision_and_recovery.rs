use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

#[path = "../../symphony-core/tests/support/fixture_route.rs"]
mod fixture_route;

use chrono::{Duration as ChronoDuration, Utc};
use nix::sys::signal::{Signal, kill, killpg};
use nix::unistd::Pid;
use symphony_core::{
    AgentError, BaseRef, BoxFuture, CancelOutcome, ClaimRequest, FinalResult, FinalResultStatus,
    Journal, JournalState, ProgressEvent, ProjectDb, ReceiptVerification, RecoveryPaths, Scheduler,
    SupervisorEvent, SupervisorLaunchSpec, SupervisorProcess, TaskId, TeardownReceiptDocument,
    Tracker, TrackerState, TurnOutcome, WorkerCommand, WorkerEvent, WorkerEventEnvelope,
    WorkerLaunch, WorkerSpawner, Workflow, WorktreeExecutionLock, WorktreeManager,
    lock_path_for_task, probe_process_alive, probe_process_group, read_and_verify_teardown_receipt,
    receipt_path_for_generation, reconcile_startup_from_disk, write_teardown_receipt_durable,
};
use symphony_trackers::{CreateTaskInput, LOCAL_TRACKER_ID, LocalTracker};
use tempfile::tempdir;
use tokio::sync::{Notify, mpsc};

fn symphony_bin() -> &'static str {
    env!("CARGO_BIN_EXE_symphony")
}

fn short_tempdir() -> tempfile::TempDir {
    let tmp_dir = Path::new("/tmp");
    if tmp_dir.is_dir()
        && let Ok(td) = tempfile::Builder::new().prefix("sc-").tempdir_in(tmp_dir)
    {
        return td;
    }
    tempdir().expect("tempdir")
}

/// RAII cleanup guard ensuring ZERO leaked child/grandchild/service/bystander processes
/// even if a test assertion fails mid-flight.
#[derive(Default)]
struct ProcessGuard {
    children: Vec<Child>,
    pids: Vec<u32>,
    pgids: Vec<u32>,
}

impl ProcessGuard {
    fn track_child(&mut self, child: Child) -> u32 {
        let pid = child.id();
        self.children.push(child);
        pid
    }

    fn track_pid(&mut self, pid: u32) {
        if pid > 1 && !self.pids.contains(&pid) {
            self.pids.push(pid);
        }
    }

    fn track_pgid(&mut self, pgid: u32) {
        if pgid > 1 && !self.pgids.contains(&pgid) {
            self.pgids.push(pgid);
        }
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        for &pgid in &self.pgids {
            let _ = killpg(Pid::from_raw(pgid as i32), Signal::SIGKILL);
        }
        for &pid in &self.pids {
            let _ = kill(Pid::from_raw(pid as i32), Signal::SIGKILL);
        }
        for child in &mut self.children {
            let _ = child.kill();
            let _ = child.wait();
        }
        // Poll briefly so killed orphans finish disappearing before test exits.
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            let any_alive = self.pids.iter().any(|&p| probe_process_alive(p));
            if !any_alive {
                break;
            }
            thread::sleep(Duration::from_millis(20));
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
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn init_temp_repo(base: &Path) -> (PathBuf, String) {
    let repo = base.join("repo");
    fs::create_dir_all(&repo).expect("mkdir repo");
    git_cmd(&repo, &["init", "-q", "-b", "main"]);
    fs::write(repo.join("README.md"), "hello\n").expect("write README");
    git_cmd(&repo, &["add", "."]);
    git_cmd(&repo, &["commit", "-q", "-m", "initial"]);
    let sha = git_cmd(&repo, &["rev-parse", "HEAD"]);
    (repo, sha)
}

/// Writes a Python fixture script that traps/ignores SIGTERM in BOTH the direct child
/// AND a spawned grandchild, writes `{child_pid, grandchild_pid, pgid}` atomically to
/// the path given in argv[1], and sleeps until forcibly SIGKILL'd (or exits cleanly if
/// argv[2] == "quick").
fn write_term_ignoring_tree_script(dir: &Path) -> PathBuf {
    let script_path = dir.join("term_ignoring_tree.py");
    let script = r#"import json, os, signal, subprocess, sys, time

pid_file = sys.argv[1]
mode = sys.argv[2] if len(sys.argv) > 2 else "hold"

signal.signal(signal.SIGTERM, signal.SIG_IGN)

if mode == "quick":
    with open("fixture-output.txt", "w") as f:
        f.write("completed worktree edit\n")
    tmp = pid_file + ".tmp"
    with open(tmp, "w") as f:
        json.dump({"child_pid": os.getpid(), "grandchild_pid": None, "pgid": os.getpgrp()}, f)
    os.replace(tmp, pid_file)
    sys.exit(0)

gc = subprocess.Popen(
    [
        sys.executable,
        "-c",
        "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)",
    ],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
)

# Wait briefly so grandchild installs its SIGTERM handler before signaling readiness.
time.sleep(0.08)

tmp = pid_file + ".tmp"
with open(tmp, "w") as f:
    json.dump({"child_pid": os.getpid(), "grandchild_pid": gc.pid, "pgid": os.getpgrp()}, f)
os.replace(tmp, pid_file)

time.sleep(60)
"#;
    fs::write(&script_path, script).expect("write fixture script");
    script_path
}

fn read_pid_file_eventually(pid_file: &Path, timeout: Duration) -> (u32, Option<u32>, u32) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(raw) = fs::read_to_string(pid_file)
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
            && let Some(cpid) = val["child_pid"].as_u64()
        {
            let gc_pid = val["grandchild_pid"].as_u64().map(|v| v as u32);
            let pgid = val["pgid"].as_u64().unwrap_or(cpid) as u32;
            return (cpid as u32, gc_pid, pgid);
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!(
        "fixture pid file `{}` did not appear within {:?}",
        pid_file.display(),
        timeout
    );
}

fn wait_for_telemetry_stage(
    telemetry_file: &Path,
    expected_stages: &[&str],
    timeout: Duration,
) -> serde_json::Value {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(raw) = fs::read_to_string(telemetry_file)
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
            && let Some(stage) = val["stage"].as_str()
            && expected_stages.contains(&stage)
        {
            return val;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let last = fs::read_to_string(telemetry_file).unwrap_or_default();
    panic!(
        "telemetry `{}` did not reach {:?} within {:?}; last={last}",
        telemetry_file.display(),
        expected_stages,
        timeout
    );
}

fn write_workflow_for_repo(dir: &Path, workspace_root: &Path, base_ref: &str) -> PathBuf {
    let wf_path = dir.join("WORKFLOW.md");
    let content = format!(
        r#"---
tracker:
  kind: local
  required_labels: []
workspace:
  root: {}
  base_ref: {}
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
    - - /usr/bin/true
---
Task {{{{ issue.identifier }}}}: {{{{ issue.title }}}}
"#,
        workspace_root.display(),
        base_ref
    );
    fs::write(&wf_path, content).expect("write workflow");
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
        .expect("run symphony cli")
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
        thread::sleep(Duration::from_millis(25));
    }
    panic!("symphony service did not become ready within 10s");
}

fn wait_until_dead(pid: u32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if !probe_process_alive(pid) {
            return true;
        }
        thread::sleep(Duration::from_millis(20));
    }
    !probe_process_alive(pid)
}

#[derive(Clone, Copy)]
enum C2PhaseMode {
    Preparing,
    Starting,
    Running,
    Verifying,
    FailToRetryWait,
}

struct C2PhaseWorker {
    mode: C2PhaseMode,
    worktree_root: PathBuf,
    locks_dir: PathBuf,
    receipts_dir: PathBuf,
    script_path: PathBuf,
    pid_file: PathBuf,
    ready_notify: Arc<Notify>,
    launch_count: Arc<AtomicUsize>,
    tracked_pids: Arc<Mutex<Vec<u32>>>,
}

impl WorkerSpawner for C2PhaseWorker {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        mut cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        _progress_tx: mpsc::Sender<ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        self.launch_count.fetch_add(1, Ordering::SeqCst);
        let mode = self.mode;
        let wt = self.worktree_root.join(launch.task_id.as_str());
        let _ = fs::create_dir_all(&wt);
        let locks_dir = self.locks_dir.clone();
        let receipts_dir = self.receipts_dir.clone();
        let script_path = self.script_path.clone();
        let pid_file = self.pid_file.clone();
        let ready_notify = self.ready_notify.clone();
        let tracked_pids = self.tracked_pids.clone();

        Box::pin(async move {
            tokio::spawn(async move {
                match mode {
                    C2PhaseMode::Preparing => {
                        // Stay in Preparing (before WorkerEvent::Prepared) until canceled.
                        ready_notify.notify_waiters();
                        let _ = cmd_rx.recv().await;
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id,
                                task_id: launch.task_id,
                                generation: launch.generation,
                                event: WorkerEvent::TeardownComplete {
                                    receipt: None,
                                    was_canceled: true,
                                    was_shutdown: false,
                                },
                            })
                            .await;
                    }
                    C2PhaseMode::FailToRetryWait => {
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id.clone(),
                                task_id: launch.task_id.clone(),
                                generation: launch.generation,
                                event: WorkerEvent::Prepared {
                                    base_commit: None,
                                    worktree_path: Some(wt),
                                    worktree_identity: None,
                                },
                            })
                            .await;
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id,
                                task_id: launch.task_id,
                                generation: launch.generation,
                                event: WorkerEvent::Failed {
                                    error: AgentError::Transient {
                                        message: "enter RetryWait".to_owned(),
                                    },
                                    teardown_receipt: None,
                                },
                            })
                            .await;
                        ready_notify.notify_waiters();
                    }
                    C2PhaseMode::Starting | C2PhaseMode::Running | C2PhaseMode::Verifying => {
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id.clone(),
                                task_id: launch.task_id.clone(),
                                generation: launch.generation,
                                event: WorkerEvent::Prepared {
                                    base_commit: None,
                                    worktree_path: Some(wt.clone()),
                                    worktree_identity: None,
                                },
                            })
                            .await;

                        if matches!(mode, C2PhaseMode::Running | C2PhaseMode::Verifying) {
                            let _ = event_tx
                                .send(WorkerEventEnvelope {
                                    tracker_id: launch.tracker_id.clone(),
                                    task_id: launch.task_id.clone(),
                                    generation: launch.generation,
                                    event: WorkerEvent::SessionOpened {
                                        session_id: format!("sess-g{}", launch.generation),
                                        thread_id: Some(format!("thr-g{}", launch.generation)),
                                    },
                                })
                                .await;
                            let _ = event_tx
                                .send(WorkerEventEnvelope {
                                    tracker_id: launch.tracker_id.clone(),
                                    task_id: launch.task_id.clone(),
                                    generation: launch.generation,
                                    event: WorkerEvent::TurnStarted {
                                        turn_id: format!("turn-g{}", launch.generation),
                                        thread_id: Some(format!("thr-g{}", launch.generation)),
                                    },
                                })
                                .await;
                        }

                        if matches!(mode, C2PhaseMode::Verifying) {
                            let _ = event_tx
                                .send(WorkerEventEnvelope {
                                    tracker_id: launch.tracker_id.clone(),
                                    task_id: launch.task_id.clone(),
                                    generation: launch.generation,
                                    event: WorkerEvent::ReadyForVerification {
                                        summary: "entering verifier under supervisor".to_owned(),
                                        teardown_receipt: None,
                                    },
                                })
                                .await;
                        }

                        let lock_path = lock_path_for_task(&locks_dir, &launch.task_id).unwrap();
                        let receipt_path = receipt_path_for_generation(
                            &receipts_dir,
                            &launch.task_id,
                            launch.generation,
                        )
                        .unwrap();

                        let mut env = BTreeMap::new();
                        env.insert("PATH".to_owned(), "/usr/bin:/bin".to_owned());

                        let spec = SupervisorLaunchSpec {
                            task_id: launch.task_id.clone(),
                            generation: launch.generation,
                            worktree_path: wt.clone(),
                            lock_path: lock_path.clone(),
                            receipt_path,
                            program: PathBuf::from("/usr/bin/python3"),
                            args: vec![
                                script_path.to_string_lossy().into_owned(),
                                pid_file.to_string_lossy().into_owned(),
                                "hold".to_owned(),
                            ],
                            env,
                            clear_env: true,
                            grace_period_ms: 200,
                            timeout_ms: None,
                            pause_after_reap_before_receipt_ms: None,
                        };

                        let mut sup = SupervisorProcess::spawn(Path::new(symphony_bin()), &spec)
                            .await
                            .expect("spawn supervisor");
                        if let Some(spid) = sup.pid() {
                            tracked_pids.lock().unwrap().push(spid);
                        }

                        // Wait for ChildSpawned before signaling readiness.
                        while let Ok(Some(ev)) = sup.next_event().await {
                            if let SupervisorEvent::ChildSpawned { child_pid, .. } = ev {
                                tracked_pids.lock().unwrap().push(child_pid);
                                break;
                            }
                        }

                        ready_notify.notify_waiters();

                        let _ = cmd_rx.recv().await;
                        let _ = sup.send_cancel("c2 cancel").await;

                        let mut receipt = None;
                        while let Ok(Some(ev)) = sup.next_event().await {
                            if let SupervisorEvent::TeardownComplete { receipt: r } = ev {
                                receipt = Some(r);
                                break;
                            }
                        }
                        let _ = sup.wait().await;

                        // Confirm execution lock is released BEFORE reporting teardown complete!
                        assert!(
                            !WorktreeExecutionLock::is_held(&lock_path).unwrap(),
                            "execution lock must be released before reporting TeardownComplete"
                        );

                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id,
                                task_id: launch.task_id,
                                generation: launch.generation,
                                event: WorkerEvent::TeardownComplete {
                                    receipt,
                                    was_canceled: true,
                                    was_shutdown: false,
                                },
                            })
                            .await;
                    }
                }
            });
            Ok(())
        })
    }
}

/// C2 (Part 1): Exercise cancellation while `Preparing`, `Starting`, `Running`,
/// `Verifying`, and `RetryWait`, with real TERM-ignoring child + grandchild trees
/// supervised by `symphony __worker-supervisor`. Verify both processes disappear,
/// execution lock is released, and valid durable teardown receipt is published.
#[tokio::test]
async fn c2_cancel_across_preparing_starting_running_verifying_and_retry_wait_with_term_ignoring_tree()
 {
    let tmp = short_tempdir();
    let script = write_term_ignoring_tree_script(tmp.path());
    let mut guard = ProcessGuard::default();

    for (label, mode, expects_supervised_tree) in [
        ("preparing", C2PhaseMode::Preparing, false),
        ("starting", C2PhaseMode::Starting, true),
        ("running", C2PhaseMode::Running, true),
        ("verifying", C2PhaseMode::Verifying, true),
        ("retry_wait", C2PhaseMode::FailToRetryWait, false),
    ] {
        let phase_dir = tmp.path().join(label);
        fs::create_dir_all(&phase_dir).unwrap();
        let db = ProjectDb::open(phase_dir.join("symphony.db")).unwrap();
        let journal = Journal::new(db.clone()).unwrap();
        let tracker = Arc::new(LocalTracker::new(db).unwrap());
        let wt_root = phase_dir.join("worktrees");
        let locks_dir = phase_dir.join("locks");
        let receipts_dir = phase_dir.join("receipts");
        fs::create_dir_all(&wt_root).unwrap();

        let task = tracker
            .add_task(CreateTaskInput {
                provider: None,
                category: None,
                idempotency_key: Some(format!("c2-{label}")),
                title: format!("C2 cancel during {label}"),
                description: None,
                priority: Some(1),
                labels: vec![],
                dependencies: vec![],
                created_at: None,
            })
            .await
            .unwrap()
            .task;

        let wf_path = write_workflow_for_repo(&phase_dir, &wt_root, "refs/heads/main");
        let wf = Workflow::load(&wf_path).unwrap();
        let pid_file = phase_dir.join("pids.json");
        let ready = Arc::new(Notify::new());
        let launches = Arc::new(AtomicUsize::new(0));
        let tracked_pids = Arc::new(Mutex::new(Vec::new()));

        let worker = Arc::new(C2PhaseWorker {
            mode,
            worktree_root: wt_root.clone(),
            locks_dir: locks_dir.clone(),
            receipts_dir: receipts_dir.clone(),
            script_path: script.clone(),
            pid_file: pid_file.clone(),
            ready_notify: ready.clone(),
            launch_count: launches.clone(),
            tracked_pids: tracked_pids.clone(),
        });

        let (scheduler, handle) = Scheduler::new(
            wf.config,
            wf.digest,
            tracker.clone(),
            journal.clone(),
            worker,
            std::sync::Arc::new(fixture_route::FixturePrecheck),
        );
        let sched_task = tokio::spawn(scheduler.run());

        // Wait until worker reaches the exact target lifecycle phase.
        let notified = ready.notified();
        tokio::time::timeout(Duration::from_secs(10), notified)
            .await
            .unwrap_or_else(|_| panic!("phase `{label}` did not become ready"));

        // Ensure scheduler has persisted the expected phase before canceling.
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(Some(rec)) = journal.get_task(tracker.tracker_id(), &task.id).await {
                let matched = match mode {
                    C2PhaseMode::Preparing => rec.state == JournalState::Preparing,
                    C2PhaseMode::Starting => {
                        rec.state == JournalState::Running && rec.session_id.is_none()
                    }
                    C2PhaseMode::Running => {
                        rec.state == JournalState::Running && rec.session_id.is_some()
                    }
                    C2PhaseMode::Verifying => rec.state == JournalState::Verifying,
                    C2PhaseMode::FailToRetryWait => rec.state == JournalState::RetryWait,
                };
                if matched {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let mut child_and_gc: Option<(u32, u32, u32)> = None;
        if expects_supervised_tree {
            let (cpid, gc_opt, pgid) = read_pid_file_eventually(&pid_file, Duration::from_secs(5));
            let gcpid = gc_opt.expect("grandchild pid must be recorded");
            guard.track_pgid(pgid);
            guard.track_pid(cpid);
            guard.track_pid(gcpid);
            for pid in tracked_pids.lock().unwrap().iter().copied() {
                guard.track_pid(pid);
            }
            assert!(
                probe_process_alive(cpid),
                "{label}: child must be alive before cancel"
            );
            assert!(
                probe_process_alive(gcpid),
                "{label}: grandchild must be alive before cancel"
            );
            let lp = lock_path_for_task(&locks_dir, &task.id).unwrap();
            assert!(
                WorktreeExecutionLock::is_held(&lp).unwrap(),
                "{label}: execution lock must be held before cancel"
            );
            child_and_gc = Some((cpid, gcpid, pgid));
        }

        // Issue cancellation!
        let outcome = handle
            .cancel_task(task.id.clone(), format!("cancel in {label}"))
            .await
            .expect("cancel_task");
        if matches!(mode, C2PhaseMode::FailToRetryWait) {
            assert_eq!(outcome, CancelOutcome::CanceledNow);
        } else {
            assert!(matches!(
                outcome,
                CancelOutcome::Canceling { generation: 1 }
            ));
        }

        // Wait until journal & tracker both reach Canceled.
        let cancel_deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let jrec = journal
                .get_task(tracker.tracker_id(), &task.id)
                .await
                .unwrap()
                .unwrap();
            let trec = tracker.get_task(task.id.as_str()).await.unwrap();
            if jrec.state == JournalState::Canceled && trec.state == TrackerState::Canceled {
                break;
            }
            assert!(
                Instant::now() < cancel_deadline,
                "{label}: did not finalize Canceled (journal={}, tracker={})",
                jrec.state,
                trec.state
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        if let Some((cpid, gcpid, pgid)) = child_and_gc {
            assert!(
                !probe_process_alive(cpid),
                "{label}: TERM-ignoring child {cpid} must disappear"
            );
            assert!(
                !probe_process_alive(gcpid),
                "{label}: TERM-ignoring grandchild {gcpid} must disappear"
            );
            assert_eq!(
                probe_process_group(pgid),
                symphony_core::GroupProbe::Gone,
                "{label}: process group {pgid} must report ESRCH"
            );
            let lp = lock_path_for_task(&locks_dir, &task.id).unwrap();
            assert!(
                !WorktreeExecutionLock::is_held(&lp).unwrap(),
                "{label}: execution lock must be released"
            );
            let rp = receipt_path_for_generation(&receipts_dir, &task.id, 1).unwrap();
            assert!(
                matches!(
                    read_and_verify_teardown_receipt(&rp, &task.id, 1, None),
                    ReceiptVerification::Valid(_)
                ),
                "{label}: valid durable teardown receipt must exist at {}",
                rp.display()
            );
            let gens = journal
                .list_generations(tracker.tracker_id(), &task.id)
                .await
                .unwrap();
            assert_eq!(gens.len(), 1);
            assert_eq!(gens[0].teardown_group_disappeared, Some(true));
        }

        assert_eq!(
            launches.load(Ordering::SeqCst),
            1,
            "{label}: zero extra workers"
        );
        let _ = handle.shutdown("done".to_owned()).await;
        let _ = sched_task.await;
    }
}

/// C2 (Part 2): Send real `SIGTERM` to the real `symphony start` service while a
/// supervised TERM-ignoring child + grandchild tree is running. Verify both disappear,
/// execution lock is released, durable teardown receipt is published, and service exits 0.
#[test]
fn c2_service_sigterm_tears_down_term_ignoring_child_and_grandchild() {
    let tmp = short_tempdir();
    let (repo, _base_sha) = init_temp_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    let wt_root = tmp.path().join("worktrees");
    let script = write_term_ignoring_tree_script(tmp.path());
    let pid_file = tmp.path().join("pids.json");
    let telemetry_file = tmp.path().join("telemetry.json");
    let wf_path = write_workflow_for_repo(tmp.path(), &wt_root, "refs/heads/main");

    let fixture_spec = serde_json::json!({
        "repo_dir": repo,
        "program": "/usr/bin/python3",
        "args": [script, pid_file, "hold"],
        "grace_period_ms": 200,
        "telemetry_file": telemetry_file,
    });
    let fixture_spec_path = tmp.path().join("fixture.json");
    fs::write(
        &fixture_spec_path,
        serde_json::to_vec_pretty(&fixture_spec).unwrap(),
    )
    .unwrap();

    // Add task offline first.
    let add_out = run_cli(
        &state_dir,
        &[
            "task",
            "add",
            "--id",
            "c2-sigterm",
            "--title",
            "SIGTERM teardown",
            "--json",
        ],
    );
    assert!(add_out.status.success());
    let added: serde_json::Value = serde_json::from_slice(&add_out.stdout).unwrap();
    let task_id = TaskId::new(added["task"]["id"].as_str().unwrap()).unwrap();

    let mut guard = ProcessGuard::default();
    let service = Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
        .arg("--state-dir")
        .arg(&state_dir)
        .args([
            "start",
            "--workflow",
            wf_path.to_str().unwrap(),
            "--test-worker",
            "supervised-fixture",
            "--fixture-spec",
            fixture_spec_path.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn symphony start");
    let service_pid = guard.track_child(service);
    wait_for_service_ready(&state_dir);

    let telemetry = wait_for_telemetry_stage(
        &telemetry_file,
        &["session_opened"],
        Duration::from_secs(10),
    );
    let sup_pid = telemetry["supervisor_pid"].as_u64().unwrap() as u32;
    guard.track_pid(sup_pid);

    let (cpid, gc_opt, pgid) = read_pid_file_eventually(&pid_file, Duration::from_secs(5));
    let gcpid = gc_opt.expect("grandchild pid");
    guard.track_pgid(pgid);
    guard.track_pid(cpid);
    guard.track_pid(gcpid);

    assert!(probe_process_alive(cpid));
    assert!(probe_process_alive(gcpid));
    let lock_path = lock_path_for_task(&state_dir.join("locks"), &task_id).unwrap();
    assert!(WorktreeExecutionLock::is_held(&lock_path).unwrap());

    // Send real SIGTERM to `symphony start`!
    kill(Pid::from_raw(service_pid as i32), Signal::SIGTERM).expect("send SIGTERM to service");

    // Wait for `symphony start` to exit cleanly.
    let status = guard.children[0].wait().expect("wait service");
    assert!(
        status.success(),
        "symphony service should exit 0 on SIGTERM graceful teardown (got {status:?})"
    );

    assert!(
        wait_until_dead(cpid, Duration::from_secs(3)),
        "child must be gone"
    );
    assert!(
        wait_until_dead(gcpid, Duration::from_secs(3)),
        "grandchild must be gone"
    );
    assert!(
        wait_until_dead(sup_pid, Duration::from_secs(3)),
        "supervisor must be gone"
    );
    assert_eq!(probe_process_group(pgid), symphony_core::GroupProbe::Gone);
    assert!(
        !WorktreeExecutionLock::is_held(&lock_path).unwrap(),
        "execution lock must be released after SIGTERM teardown"
    );

    let receipt_path =
        receipt_path_for_generation(&state_dir.join("receipts"), &task_id, 1).unwrap();
    assert!(matches!(
        read_and_verify_teardown_receipt(&receipt_path, &task_id, 1, None),
        ReceiptVerification::Valid(_)
    ));

    // Offline status check: shutdown checkpointed the task (Queued), NOT user-canceled.
    let show = run_cli(&state_dir, &["task", "show", task_id.as_str(), "--json"]);
    assert!(show.status.success());
    let view: serde_json::Value = serde_json::from_slice(&show.stdout).unwrap();
    assert_eq!(view["journal_state"], "Queued");
}

/// C3 (Part 1): Real `SIGKILL` of the `symphony start` controller at all three crash windows:
/// 1. Just before spawn -> free lock, missing receipt -> fenced `Blocked` on restart.
/// 2. After spawn before session ID persistence -> supervisor sees stdin EOF, tears down
///    TERM-ignoring child + grandchild, writes durable receipt, releases lock -> automatic
///    recovery permitted on restart with no overlapping generation.
/// 3. After turn completes before outcome commits -> valid durable receipt on disk while
///    journal still `Running` -> automatic recovery permitted on restart with worktree preserved.
#[tokio::test]
async fn c3_controller_sigkill_before_spawn_after_spawn_and_after_turn_complete() {
    let tmp = short_tempdir();
    let script = write_term_ignoring_tree_script(tmp.path());
    let mut guard = ProcessGuard::default();

    // --- Window 1: Kill controller just before spawn ---
    {
        let dir = tmp.path().join("win1_before_spawn");
        fs::create_dir_all(&dir).unwrap();
        let (repo, _) = init_temp_repo(&dir);
        let state_dir = dir.join("state");
        let wt_root = dir.join("worktrees");
        let telemetry_file = dir.join("telemetry.json");
        let wf_path = write_workflow_for_repo(&dir, &wt_root, "refs/heads/main");

        let spec = serde_json::json!({
            "repo_dir": repo,
            "program": "/usr/bin/python3",
            "args": [script, dir.join("pids.json"), "hold"],
            "grace_period_ms": 200,
            "pause_before_spawn_ms": 15000,
            "telemetry_file": telemetry_file,
        });
        let spec_path = dir.join("fixture.json");
        fs::write(&spec_path, serde_json::to_vec_pretty(&spec).unwrap()).unwrap();

        let add = run_cli(
            &state_dir,
            &[
                "task",
                "add",
                "--id",
                "c3-w1",
                "--title",
                "Window 1 before spawn",
                "--json",
            ],
        );
        assert!(
            add.status.success(),
            "task add w1 failed: {}",
            String::from_utf8_lossy(&add.stderr)
        );
        let task_id = TaskId::new(
            serde_json::from_slice::<serde_json::Value>(&add.stdout).unwrap()["task"]["id"]
                .as_str()
                .unwrap(),
        )
        .unwrap();

        let svc = Command::new(symphony_bin())
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .arg("--state-dir")
            .arg(&state_dir)
            .args([
                "start",
                "--workflow",
                wf_path.to_str().unwrap(),
                "--test-worker",
                "supervised-fixture",
                "--fixture-spec",
                spec_path.to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let svc_pid = guard.track_child(svc);
        wait_for_telemetry_stage(&telemetry_file, &["preparing"], Duration::from_secs(10));

        // Kill controller with SIGKILL right before spawn!
        kill(Pid::from_raw(svc_pid as i32), Signal::SIGKILL).unwrap();
        let _ = guard.children.last_mut().unwrap().wait();

        // Restart the REAL `symphony start` service and inspect the journal + active workers.
        let svc2 = Command::new(symphony_bin())
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .arg("--state-dir")
            .arg(&state_dir)
            .args([
                "start",
                "--workflow",
                wf_path.to_str().unwrap(),
                "--test-worker",
                "hold",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        guard.track_child(svc2);
        wait_for_service_ready(&state_dir);

        let st = run_cli(&state_dir, &["status", "--json"]);
        assert!(st.status.success());
        let st_json: serde_json::Value = serde_json::from_slice(&st.stdout).unwrap();
        assert_eq!(
            st_json["active_workers"].as_array().unwrap().len(),
            0,
            "window 1 fenced task must launch zero overlapping generations"
        );

        let show = run_cli(&state_dir, &["task", "show", task_id.as_str(), "--json"]);
        assert!(show.status.success());
        let view: serde_json::Value = serde_json::from_slice(&show.stdout).unwrap();
        assert_eq!(view["journal_state"], "Blocked");
        assert_eq!(view["journal"]["fenced"], true);
        assert!(
            PathBuf::from(view["journal"]["worktree_path"].as_str().unwrap()).is_dir(),
            "worktree retained after window 1 fence"
        );

        let stop = run_cli(&state_dir, &["stop", "--json"]);
        assert!(stop.status.success());
        let _ = guard.children.last_mut().unwrap().wait();
    }

    // --- Window 2: Kill controller after spawn before session ID persistence ---
    {
        let dir = tmp.path().join("win2_after_spawn");
        fs::create_dir_all(&dir).unwrap();
        let (repo, _) = init_temp_repo(&dir);
        let state_dir = dir.join("state");
        let wt_root = dir.join("worktrees");
        let pid_file = dir.join("pids.json");
        let telemetry_file = dir.join("telemetry.json");
        let wf_path = write_workflow_for_repo(&dir, &wt_root, "refs/heads/main");

        let spec = serde_json::json!({
            "repo_dir": repo,
            "program": "/usr/bin/python3",
            "args": [script, pid_file, "hold"],
            "grace_period_ms": 200,
            "pause_before_session_ms": 15000,
            "telemetry_file": telemetry_file,
        });
        let spec_path = dir.join("fixture.json");
        fs::write(&spec_path, serde_json::to_vec_pretty(&spec).unwrap()).unwrap();

        let add = run_cli(
            &state_dir,
            &[
                "task",
                "add",
                "--id",
                "c3-w2",
                "--title",
                "Window 2 after spawn",
                "--json",
            ],
        );
        assert!(
            add.status.success(),
            "task add w2 failed: {}",
            String::from_utf8_lossy(&add.stderr)
        );
        let task_id = TaskId::new(
            serde_json::from_slice::<serde_json::Value>(&add.stdout).unwrap()["task"]["id"]
                .as_str()
                .unwrap(),
        )
        .unwrap();

        let svc = Command::new(symphony_bin())
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .arg("--state-dir")
            .arg(&state_dir)
            .args([
                "start",
                "--workflow",
                wf_path.to_str().unwrap(),
                "--test-worker",
                "supervised-fixture",
                "--fixture-spec",
                spec_path.to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let svc_pid = guard.track_child(svc);

        let tel = wait_for_telemetry_stage(&telemetry_file, &["spawned"], Duration::from_secs(10));
        let sup_pid = tel["supervisor_pid"].as_u64().unwrap() as u32;
        guard.track_pid(sup_pid);
        let (cpid, gc_opt, pgid) = read_pid_file_eventually(&pid_file, Duration::from_secs(5));
        let gcpid = gc_opt.expect("grandchild pid");
        guard.track_pgid(pgid);
        guard.track_pid(cpid);
        guard.track_pid(gcpid);

        // Confirm session_id has NOT been persisted yet before SIGKILL.
        let show_before = run_cli(&state_dir, &["task", "show", task_id.as_str(), "--json"]);
        let view_before: serde_json::Value = serde_json::from_slice(&show_before.stdout).unwrap();
        assert!(view_before["journal"]["session_id"].is_null());

        // SIGKILL the controller! Supervisor must detect stdin EOF and tear down the group!
        kill(Pid::from_raw(svc_pid as i32), Signal::SIGKILL).unwrap();
        let _ = guard.children.last_mut().unwrap().wait();

        assert!(
            wait_until_dead(cpid, Duration::from_secs(5)),
            "child must die on controller EOF"
        );
        assert!(
            wait_until_dead(gcpid, Duration::from_secs(5)),
            "grandchild must die on controller EOF"
        );
        assert!(
            wait_until_dead(sup_pid, Duration::from_secs(5)),
            "supervisor must exit after receipt"
        );
        assert_eq!(probe_process_group(pgid), symphony_core::GroupProbe::Gone);

        let lock_path = lock_path_for_task(&state_dir.join("locks"), &task_id).unwrap();
        assert!(!WorktreeExecutionLock::is_held(&lock_path).unwrap());

        let receipt_path =
            receipt_path_for_generation(&state_dir.join("receipts"), &task_id, 1).unwrap();
        assert!(matches!(
            read_and_verify_teardown_receipt(&receipt_path, &task_id, 1, None),
            ReceiptVerification::Valid(_)
        ));

        // Restart the REAL `symphony start` service: valid receipt permits automatic recovery
        // into generation 2 with zero overlap against dead generation 1!
        let svc2 = Command::new(symphony_bin())
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .arg("--state-dir")
            .arg(&state_dir)
            .args([
                "start",
                "--workflow",
                wf_path.to_str().unwrap(),
                "--test-worker",
                "hold",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        guard.track_child(svc2);
        wait_for_service_ready(&state_dir);

        let dl = Instant::now() + Duration::from_secs(5);
        loop {
            let show = run_cli(&state_dir, &["task", "show", task_id.as_str(), "--json"]);
            let view: serde_json::Value = serde_json::from_slice(&show.stdout).unwrap();
            if view["journal"]["current_generation"].as_u64() == Some(2)
                && view["journal"]["fenced"] == false
            {
                break;
            }
            assert!(
                Instant::now() < dl,
                "window 2 did not automatically recover to generation 2: {view}"
            );
            thread::sleep(Duration::from_millis(25));
        }

        let stop = run_cli(&state_dir, &["stop", "--json"]);
        assert!(stop.status.success());
        let _ = guard.children.last_mut().unwrap().wait();
    }

    // --- Window 3: Kill controller after turn completes before outcome commits ---
    {
        let dir = tmp.path().join("win3_after_turn_before_commit");
        fs::create_dir_all(&dir).unwrap();
        let (repo, _) = init_temp_repo(&dir);
        let state_dir = dir.join("state");
        let wt_root = dir.join("worktrees");
        let pid_file = dir.join("pids.json");
        let telemetry_file = dir.join("telemetry.json");
        let wf_path = write_workflow_for_repo(&dir, &wt_root, "refs/heads/main");

        let spec = serde_json::json!({
            "repo_dir": repo,
            "program": "/usr/bin/python3",
            "args": [script, pid_file, "quick"],
            "grace_period_ms": 200,
            "pause_after_turn_before_commit_ms": 15000,
            "telemetry_file": telemetry_file,
        });
        let spec_path = dir.join("fixture.json");
        fs::write(&spec_path, serde_json::to_vec_pretty(&spec).unwrap()).unwrap();

        let add = run_cli(
            &state_dir,
            &[
                "task",
                "add",
                "--id",
                "c3-w3",
                "--title",
                "Window 3 after turn",
                "--json",
            ],
        );
        assert!(
            add.status.success(),
            "task add w3 failed: {}",
            String::from_utf8_lossy(&add.stderr)
        );
        let task_id = TaskId::new(
            serde_json::from_slice::<serde_json::Value>(&add.stdout).unwrap()["task"]["id"]
                .as_str()
                .unwrap(),
        )
        .unwrap();

        let svc = Command::new(symphony_bin())
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .arg("--state-dir")
            .arg(&state_dir)
            .args([
                "start",
                "--workflow",
                wf_path.to_str().unwrap(),
                "--test-worker",
                "supervised-fixture",
                "--fixture-spec",
                spec_path.to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let svc_pid = guard.track_child(svc);

        let tel = wait_for_telemetry_stage(
            &telemetry_file,
            &["turn_completed_before_commit"],
            Duration::from_secs(10),
        );
        let wt_path = PathBuf::from(tel["worktree_path"].as_str().unwrap());
        assert!(wt_path.join("fixture-output.txt").is_file());

        // SIGKILL controller AFTER turn completed & receipt published, BEFORE outcome committed!
        kill(Pid::from_raw(svc_pid as i32), Signal::SIGKILL).unwrap();
        let _ = guard.children.last_mut().unwrap().wait();

        let db = ProjectDb::open(state_dir.join("symphony.db")).unwrap();
        let journal = Journal::new(db).unwrap();
        let tracker_id = symphony_core::TrackerId::new(LOCAL_TRACKER_ID).unwrap();
        let before_rec = journal
            .get_task(&tracker_id, &task_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before_rec.state, JournalState::Running);

        let report = reconcile_startup_from_disk(
            &journal,
            &tracker_id,
            None,
            &RecoveryPaths::new(state_dir.join("locks"), state_dir.join("receipts")),
            Utc::now(),
        )
        .await
        .unwrap();
        assert_eq!(report.recovered_to_retry, vec![task_id.clone()]);
        assert!(
            wt_path.join("fixture-output.txt").is_file(),
            "worktree files preserved"
        );
    }
}

/// C3 (Part 2): Abrupt supervisor `SIGKILL` (both while descendants alive AND after reap
/// before receipt publication), no signals to unrelated PIDs, and explicit side-by-side
/// comparison of free lock + valid receipt vs free lock + missing/stale receipt vs held lock.
#[tokio::test]
async fn c3_supervisor_sigkill_and_lock_receipt_comparison_and_no_pid_signaling() {
    let tmp = short_tempdir();
    let script = write_term_ignoring_tree_script(tmp.path());
    let mut guard = ProcessGuard::default();

    // Spawn an unrelated bystander process to prove recovery NEVER signals arbitrary PIDs.
    let bystander = Command::new("/bin/sleep")
        .arg("60")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn bystander");
    let bystander_pid = guard.track_child(bystander);

    let db = ProjectDb::open(tmp.path().join("symphony.db")).unwrap();
    let journal = Journal::new(db.clone()).unwrap();
    let tracker = Arc::new(LocalTracker::new(db).unwrap());
    let tracker_id = tracker.tracker_id().clone();
    let locks_dir = tmp.path().join("locks");
    let receipts_dir = tmp.path().join("receipts");
    let wt_root = tmp.path().join("worktrees");
    fs::create_dir_all(&wt_root).unwrap();
    let wf_path = write_workflow_for_repo(tmp.path(), &wt_root, "refs/heads/main");
    let wf = Workflow::load(&wf_path).unwrap();

    // Helper to create & claim a task in SQLite.
    let claim_task = |key: &str| {
        let tracker = tracker.clone();
        let journal = journal.clone();
        let digest = wf.digest.clone();
        let key = key.to_owned();
        async move {
            let task = tracker
                .add_task(CreateTaskInput {
                    provider: None,
                    category: None,
                    idempotency_key: Some(key.clone()),
                    title: format!("Task {key}"),
                    description: None,
                    priority: Some(1),
                    labels: vec![],
                    dependencies: vec![],
                    created_at: None,
                })
                .await
                .unwrap()
                .task;
            let receipt = journal
                .claim_task_atomic(
                    ClaimRequest {
                        resolved_route: None,
                        tracker_id: tracker.tracker_id().clone(),
                        task_id: task.id.clone(),
                        expected_tracker_revision: task.revision,
                        expected_retry_generation: None,
                        required_labels: vec![],
                        workflow_digest: digest,
                        max_task_turns: 8,
                        task_timeout_seconds: 3600,
                        now: Utc::now(),
                    },
                    tracker.local_tx_hook(),
                )
                .await
                .unwrap();
            (task.id, receipt.generation)
        }
    };

    // Case 1: Kill supervisor with SIGKILL while TERM-ignoring child + grandchild are alive!
    let (task_sup_kill_alive, gen1) = claim_task("sup-kill-alive").await;
    let wt1 = wt_root.join(task_sup_kill_alive.as_str());
    fs::create_dir_all(&wt1).unwrap();
    let lock1 = lock_path_for_task(&locks_dir, &task_sup_kill_alive).unwrap();
    let rcpt1 = receipt_path_for_generation(&receipts_dir, &task_sup_kill_alive, gen1).unwrap();
    let pid_file1 = tmp.path().join("pids_alive.json");

    let mut sup1 = SupervisorProcess::spawn(
        Path::new(symphony_bin()),
        &SupervisorLaunchSpec {
            task_id: task_sup_kill_alive.clone(),
            generation: gen1,
            worktree_path: wt1.clone(),
            lock_path: lock1.clone(),
            receipt_path: rcpt1.clone(),
            program: PathBuf::from("/usr/bin/python3"),
            args: vec![
                script.to_string_lossy().into_owned(),
                pid_file1.to_string_lossy().into_owned(),
                "hold".to_owned(),
            ],
            env: BTreeMap::from([("PATH".to_owned(), "/usr/bin:/bin".to_owned())]),
            clear_env: true,
            grace_period_ms: 200,
            timeout_ms: None,
            pause_after_reap_before_receipt_ms: None,
        },
    )
    .await
    .unwrap();
    let sup1_pid = sup1.pid().unwrap();
    guard.track_pid(sup1_pid);
    while let Ok(Some(ev)) = sup1.next_event().await {
        if matches!(ev, SupervisorEvent::ChildSpawned { .. }) {
            break;
        }
    }
    let (orphan_child, orphan_gc_opt, orphan_pgid) =
        read_pid_file_eventually(&pid_file1, Duration::from_secs(5));
    let orphan_gc = orphan_gc_opt.unwrap();
    guard.track_pgid(orphan_pgid);
    guard.track_pid(orphan_child);
    guard.track_pid(orphan_gc);
    assert!(WorktreeExecutionLock::is_held(&lock1).unwrap());

    // SIGKILL supervisor directly while descendants are alive!
    kill(Pid::from_raw(sup1_pid as i32), Signal::SIGKILL).unwrap();
    let _ = sup1.wait().await;

    // P-C rule verified: lock freed immediately (O_CLOEXEC), descendants STILL alive, no receipt!
    assert!(
        !WorktreeExecutionLock::is_held(&lock1).unwrap(),
        "O_CLOEXEC must prevent descendants from holding the lock after supervisor SIGKILL"
    );
    assert!(
        probe_process_alive(orphan_child),
        "orphan child still alive"
    );
    assert!(
        probe_process_alive(orphan_gc),
        "orphan grandchild still alive"
    );
    assert!(
        !rcpt1.exists(),
        "abruptly killed supervisor wrote no receipt"
    );

    // Case 2: Kill supervisor with SIGKILL AFTER direct-child reap BEFORE receipt publication!
    let (task_sup_kill_pre_rcpt, gen2) = claim_task("sup-kill-pre-receipt").await;
    let wt2 = wt_root.join(task_sup_kill_pre_rcpt.as_str());
    fs::create_dir_all(&wt2).unwrap();
    let lock2 = lock_path_for_task(&locks_dir, &task_sup_kill_pre_rcpt).unwrap();
    let rcpt2 = receipt_path_for_generation(&receipts_dir, &task_sup_kill_pre_rcpt, gen2).unwrap();
    let pid_file2 = tmp.path().join("pids_quick.json");

    let mut sup2 = SupervisorProcess::spawn(
        Path::new(symphony_bin()),
        &SupervisorLaunchSpec {
            task_id: task_sup_kill_pre_rcpt.clone(),
            generation: gen2,
            worktree_path: wt2.clone(),
            lock_path: lock2.clone(),
            receipt_path: rcpt2.clone(),
            program: PathBuf::from("/usr/bin/python3"),
            args: vec![
                script.to_string_lossy().into_owned(),
                pid_file2.to_string_lossy().into_owned(),
                "quick".to_owned(),
            ],
            env: BTreeMap::from([("PATH".to_owned(), "/usr/bin:/bin".to_owned())]),
            clear_env: true,
            grace_period_ms: 200,
            timeout_ms: None,
            pause_after_reap_before_receipt_ms: Some(15_000),
        },
    )
    .await
    .unwrap();
    let sup2_pid = sup2.pid().unwrap();
    guard.track_pid(sup2_pid);
    while let Ok(Some(ev)) = sup2.next_event().await {
        if let SupervisorEvent::ChildReaped {
            group_disappeared, ..
        } = ev
        {
            assert!(group_disappeared);
            break;
        }
    }
    kill(Pid::from_raw(sup2_pid as i32), Signal::SIGKILL).unwrap();
    let _ = sup2.wait().await;
    assert!(!WorktreeExecutionLock::is_held(&lock2).unwrap());
    assert!(!rcpt2.exists());

    // Case 3: Free lock + VALID receipt for gen 1 (automatic recovery permitted).
    let (task_valid, gen_v) = claim_task("free-lock-valid-receipt").await;
    let wt_v = wt_root.join(task_valid.as_str());
    fs::create_dir_all(&wt_v).unwrap();
    let rcpt_v = receipt_path_for_generation(&receipts_dir, &task_valid, gen_v).unwrap();
    write_teardown_receipt_durable(
        &rcpt_v,
        &TeardownReceiptDocument {
            schema_version: 1,
            task_id: task_valid.clone(),
            generation: gen_v,
            worktree_path: wt_v,
            confirmed_at: Utc::now(),
            exit_status: Some(0),
            signal: None,
            child_reaped: true,
            group_disappeared: true,
            escalated_to_sigkill: false,
            termination_reason: "clean exit".to_owned(),
        },
    )
    .unwrap();

    // Case 4: Free lock + STALE receipt (receipt for gen 1 while journal is on gen 2).
    let (task_stale, gen_s1) = claim_task("free-lock-stale-receipt").await;
    let wt_s = wt_root.join(task_stale.as_str());
    fs::create_dir_all(&wt_s).unwrap();
    // Write a receipt for gen 1, advance task to gen 2, leave gen 2 receipt missing!
    let rcpt_s1 = receipt_path_for_generation(&receipts_dir, &task_stale, gen_s1).unwrap();
    write_teardown_receipt_durable(
        &rcpt_s1,
        &TeardownReceiptDocument {
            schema_version: 1,
            task_id: task_stale.clone(),
            generation: gen_s1,
            worktree_path: wt_s.clone(),
            confirmed_at: Utc::now(),
            exit_status: Some(0),
            signal: None,
            child_reaped: true,
            group_disappeared: true,
            escalated_to_sigkill: false,
            termination_reason: "gen 1 done".to_owned(),
        },
    )
    .unwrap();
    journal
        .release_to_queued(
            &tracker_id,
            &task_stale,
            gen_s1,
            "release gen 1".to_owned(),
            10,
            None,
            Utc::now(),
        )
        .await
        .unwrap();
    let stale_task_row = tracker.get_task(task_stale.as_str()).await.unwrap();
    let gen_s2 = journal
        .claim_task_atomic(
            ClaimRequest {
                resolved_route: None,
                tracker_id: tracker_id.clone(),
                task_id: task_stale.clone(),
                expected_tracker_revision: stale_task_row.revision,
                expected_retry_generation: None,
                required_labels: vec![],
                workflow_digest: wf.digest.clone(),
                max_task_turns: 8,
                task_timeout_seconds: 3600,
                now: Utc::now(),
            },
            tracker.local_tx_hook(),
        )
        .await
        .unwrap()
        .generation;
    assert_eq!(gen_s2, 2);

    // Case 5: Execution lock STILL HELD -> must stay in Recovering, NO replacement!
    let (task_held, gen_h) = claim_task("held-lock-recovering").await;
    let lock_h = lock_path_for_task(&locks_dir, &task_held).unwrap();
    let held_guard = WorktreeExecutionLock::try_acquire(&lock_h)
        .unwrap()
        .expect("acquire held lock");

    // Run startup reconciliation!
    let report = reconcile_startup_from_disk(
        &journal,
        &tracker_id,
        tracker.local_tx_hook(),
        &RecoveryPaths::new(locks_dir.clone(), receipts_dir.clone()),
        Utc::now(),
    )
    .await
    .unwrap();

    assert_eq!(
        report.recovered_to_retry,
        vec![task_valid.clone()],
        "ONLY free lock + valid generation receipt permits automatic recovery"
    );
    assert_eq!(report.locked_recovering, vec![task_held.clone()]);
    for fenced_id in [&task_sup_kill_alive, &task_sup_kill_pre_rcpt, &task_stale] {
        assert!(
            report.fenced_blocked.contains(fenced_id),
            "expected `{fenced_id}` to be fenced Blocked"
        );
        let rec = journal
            .get_task(&tracker_id, fenced_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rec.state, JournalState::Blocked);
        assert!(rec.fenced);
    }

    // Confirm stale receipt reason specifically surfaced stale generation.
    let stale_rec = journal
        .get_task(&tracker_id, &task_stale)
        .await
        .unwrap()
        .unwrap();
    assert!(
        stale_rec
            .block_reason
            .as_deref()
            .unwrap_or("")
            .contains("stale receipt for generation 1"),
        "expected stale generation explanation, got {:?}",
        stale_rec.block_reason
    );

    // Confirm recovery NEVER signaled the unrelated bystander PID OR the orphaned descendants!
    assert!(
        probe_process_alive(bystander_pid),
        "bystander PID must be untouched"
    );
    assert!(
        probe_process_alive(orphan_child),
        "recovery must never signal journal PIDs"
    );
    assert!(
        probe_process_alive(orphan_gc),
        "recovery must never signal journal PIDs"
    );

    // Confirm held-lock task stays in Recovering (never dispatches overlapping generation).
    let held_rec = journal
        .get_task(&tracker_id, &task_held)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(held_rec.state, JournalState::Recovering);
    assert_eq!(held_rec.current_generation, gen_h);
    drop(held_guard);
    // ProcessGuard Drop cleans up orphan_child, orphan_gc, and bystander_pid!
}

struct RaceCompletionWorker {
    worktree_root: PathBuf,
    repo_dir: PathBuf,
    complete_gate: Arc<Notify>,
    ready_notify: Arc<Notify>,
    launch_count: Arc<AtomicUsize>,
    fail_first_then_retry: bool,
}

impl WorkerSpawner for RaceCompletionWorker {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        mut cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        _progress_tx: mpsc::Sender<ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let count = self.launch_count.fetch_add(1, Ordering::SeqCst) + 1;
        let repo_dir = self.repo_dir.clone();
        let wt_root = self.worktree_root.clone();
        let complete_gate = self.complete_gate.clone();
        let ready_notify = self.ready_notify.clone();
        let fail_first = self.fail_first_then_retry;

        Box::pin(async move {
            tokio::spawn(async move {
                let mgr = WorktreeManager::new(&repo_dir, &wt_root).unwrap();
                let existing = launch
                    .worktree_identity
                    .as_deref()
                    .and_then(|s| symphony_core::WorktreeRecord::from_identity_string(s).ok());
                let rec = mgr
                    .prepare_worktree(
                        &launch.task_id,
                        &BaseRef::QualifiedRef("refs/heads/main".to_owned()),
                        existing.as_ref(),
                    )
                    .unwrap();
                let untracked = rec.worktree_path.join("preserve-on-cancel.txt");
                fs::write(&untracked, "must never be deleted on cancel\n").unwrap();

                let _ = event_tx
                    .send(WorkerEventEnvelope {
                        tracker_id: launch.tracker_id.clone(),
                        task_id: launch.task_id.clone(),
                        generation: launch.generation,
                        event: WorkerEvent::Prepared {
                            base_commit: Some(rec.base_commit.clone()),
                            worktree_path: Some(rec.worktree_path.clone()),
                            worktree_identity: Some(rec.to_identity_string().unwrap()),
                        },
                    })
                    .await;

                if fail_first && count == 1 {
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id: launch.tracker_id,
                            task_id: launch.task_id,
                            generation: launch.generation,
                            event: WorkerEvent::Failed {
                                error: AgentError::Transient {
                                    message: "force RetryWait for race".to_owned(),
                                },
                                teardown_receipt: None,
                            },
                        })
                        .await;
                    ready_notify.notify_waiters();
                    return;
                }

                ready_notify.notify_waiters();

                tokio::select! {
                    _ = complete_gate.notified() => {
                        // Emit TurnCompleted + ReadyForVerification + VerificationPassed in a burst
                        // racing directly against OperatorCancel!
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id.clone(),
                                task_id: launch.task_id.clone(),
                                generation: launch.generation,
                                event: WorkerEvent::TurnCompleted {
                                    turn_id: "turn-race-1".to_owned(),
                                    outcome: TurnOutcome::Completed {
                                        final_result: FinalResult {
                                            status: FinalResultStatus::ReadyForReview,
                                            summary: "raced turn completion".to_owned(),
                                        },
                                    },
                                },
                            })
                            .await;
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id.clone(),
                                task_id: launch.task_id.clone(),
                                generation: launch.generation,
                                event: WorkerEvent::ReadyForVerification {
                                    summary: "raced ready".to_owned(),
                                    teardown_receipt: None,
                                },
                            })
                            .await;
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id,
                                task_id: launch.task_id,
                                generation: launch.generation,
                                event: WorkerEvent::VerificationPassed {
                                    worktree_content_digest: "race-digest".to_owned(),
                                    evidence_path: None,
                                    summary: "raced verification pass".to_owned(),
                                },
                            })
                            .await;
                    }
                    _ = cmd_rx.recv() => {
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id,
                                task_id: launch.task_id,
                                generation: launch.generation,
                                event: WorkerEvent::TeardownComplete {
                                    receipt: None,
                                    was_canceled: true,
                                    was_shutdown: false,
                                },
                            })
                            .await;
                    }
                }
            });
            Ok(())
        })
    }
}

/// C4: Race cancellation with turn completion and retry expiry; repeat cancellation
/// and restart TWICE (including against the real `symphony start` binary). Verify
/// canceled tasks remain `Canceled` with ZERO extra workers and worktrees/files preserved.
#[tokio::test]
async fn c4_race_cancel_with_turn_completion_and_retry_expiry_and_repeat_restarts() {
    let tmp = short_tempdir();
    let (repo, _base_sha) = init_temp_repo(tmp.path());
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let wt_root = tmp.path().join("worktrees");
    let wf_path = write_workflow_for_repo(tmp.path(), &wt_root, "refs/heads/main");
    let wf = Workflow::load(&wf_path).unwrap();

    // --- Race 1: Cancellation vs Turn Completion ---
    let db = ProjectDb::open(state_dir.join("symphony.db")).unwrap();
    let journal = Journal::new(db.clone()).unwrap();
    let tracker = Arc::new(LocalTracker::new(db).unwrap());

    let task_turn_race = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: Some("c4-turn-race".to_owned()),
            title: "Cancel vs turn completion".to_owned(),
            description: None,
            priority: Some(1),
            labels: vec![],
            dependencies: vec![],
            created_at: None,
        })
        .await
        .unwrap()
        .task;

    let complete_gate = Arc::new(Notify::new());
    let ready1 = Arc::new(Notify::new());
    let launches1 = Arc::new(AtomicUsize::new(0));
    let worker1 = Arc::new(RaceCompletionWorker {
        worktree_root: wt_root.clone(),
        repo_dir: repo.clone(),
        complete_gate: complete_gate.clone(),
        ready_notify: ready1.clone(),
        launch_count: launches1.clone(),
        fail_first_then_retry: false,
    });

    let (scheduler, handle) = Scheduler::new(
        wf.config.clone(),
        wf.digest.clone(),
        tracker.clone(),
        journal.clone(),
        worker1,
        std::sync::Arc::new(fixture_route::FixturePrecheck),
    );
    let sched_task = tokio::spawn(scheduler.run());

    tokio::time::timeout(Duration::from_secs(10), ready1.notified())
        .await
        .expect("worker1 ready");

    // Trigger turn completion burst AND operator cancel concurrently!
    complete_gate.notify_waiters();
    let cancel_res = handle
        .cancel_task(task_turn_race.id.clone(), "race cancel vs turn".to_owned())
        .await
        .unwrap();
    assert!(matches!(
        cancel_res,
        CancelOutcome::Canceling { .. } | CancelOutcome::CanceledNow
    ));

    // Wait for settlement to Canceled.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let j = journal
            .get_task(tracker.tracker_id(), &task_turn_race.id)
            .await
            .unwrap()
            .unwrap();
        let t = tracker.get_task(task_turn_race.id.as_str()).await.unwrap();
        if j.state == JournalState::Canceled && t.state == TrackerState::Canceled {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "turn-race task did not finalize Canceled (journal={}, tracker={})",
            j.state,
            t.state
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Repeat cancellation -> idempotent AlreadyCanceled!
    assert_eq!(
        handle
            .cancel_task(task_turn_race.id.clone(), "repeat cancel".to_owned())
            .await
            .unwrap(),
        CancelOutcome::AlreadyCanceled
    );

    let wt_turn_race = wt_root.join(task_turn_race.id.as_str());
    assert!(
        wt_turn_race.join("preserve-on-cancel.txt").is_file(),
        "worktree and untracked file must be preserved after cancel"
    );

    let _ = handle.shutdown("done race 1".to_owned()).await;
    let _ = sched_task.await;
    assert_eq!(launches1.load(Ordering::SeqCst), 1);

    // --- Race 2: Cancellation vs RetryWait Expiry ---
    let task_retry_race = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: Some("c4-retry-race".to_owned()),
            title: "Cancel vs retry expiry".to_owned(),
            description: None,
            priority: Some(1),
            labels: vec![],
            dependencies: vec![],
            created_at: None,
        })
        .await
        .unwrap()
        .task;

    let ready2 = Arc::new(Notify::new());
    let launches2 = Arc::new(AtomicUsize::new(0));
    let worker2 = Arc::new(RaceCompletionWorker {
        worktree_root: wt_root.clone(),
        repo_dir: repo.clone(),
        complete_gate: Arc::new(Notify::new()),
        ready_notify: ready2.clone(),
        launch_count: launches2.clone(),
        fail_first_then_retry: true,
    });
    let mut fast_cfg = wf.config.clone();
    fast_cfg.agent.retry_base_backoff_seconds = 1;
    let (scheduler2, handle2) = Scheduler::new(
        fast_cfg.clone(),
        wf.digest.clone(),
        tracker.clone(),
        journal.clone(),
        worker2,
        std::sync::Arc::new(fixture_route::FixturePrecheck),
    );
    let sched_task2 = tokio::spawn(scheduler2.run());

    tokio::time::timeout(Duration::from_secs(10), ready2.notified())
        .await
        .expect("worker2 entered RetryWait");
    // Wait until RetryWait is durable.
    let dl = Instant::now() + Duration::from_secs(5);
    while Instant::now() < dl {
        if let Ok(Some(r)) = journal
            .get_task(tracker.tracker_id(), &task_retry_race.id)
            .await
            && r.state == JournalState::RetryWait
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Move retry_due_at into the past so retry is IMMEDIATELY due, then race cancel + trigger_tick!
    journal
        .seed_task_record(symphony_core::SeedJournalTask {
            tracker_id: tracker.tracker_id().clone(),
            task_id: task_retry_race.id.clone(),
            state: JournalState::RetryWait,
            current_generation: 1,
            claimed_generation: Some(1),
            failure_count: 1,
            task_turns_used: 0,
            retry_due_at: Some(Utc::now() - ChronoDuration::seconds(1)),
            block_reason: None,
            fenced: false,
            verified_content_digest: None,
            evidence_path: None,
            worktree_path: Some(wt_root.join(task_retry_race.id.as_str())),
            base_commit: None,
            now: Utc::now(),
        })
        .await
        .unwrap();

    let (tick_res, cancel_retry_res) = tokio::join!(
        handle2.trigger_tick(),
        handle2.cancel_task(
            task_retry_race.id.clone(),
            "race cancel vs retry expiry".to_owned()
        ),
    );
    tick_res.unwrap();
    cancel_retry_res.unwrap();

    // Wait for settlement to Canceled.
    let dl2 = Instant::now() + Duration::from_secs(5);
    loop {
        let j = journal
            .get_task(tracker.tracker_id(), &task_retry_race.id)
            .await
            .unwrap()
            .unwrap();
        let t = tracker.get_task(task_retry_race.id.as_str()).await.unwrap();
        if j.state == JournalState::Canceled && t.state == TrackerState::Canceled {
            break;
        }
        assert!(
            Instant::now() < dl2,
            "retry-race task did not reach Canceled"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Repeat cancel -> AlreadyCanceled.
    assert_eq!(
        handle2
            .cancel_task(task_retry_race.id.clone(), "repeat cancel 2".to_owned())
            .await
            .unwrap(),
        CancelOutcome::AlreadyCanceled
    );

    let _ = handle2.shutdown("done race 2".to_owned()).await;
    let _ = sched_task2.await;
    drop(tracker);
    drop(journal);

    // --- Repeat cancellation & restart the REAL `symphony start` binary TWICE ---
    let mut guard = ProcessGuard::default();
    for restart_round in 1..=2 {
        let svc = Command::new(symphony_bin())
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .arg("--state-dir")
            .arg(&state_dir)
            .args([
                "start",
                "--workflow",
                wf_path.to_str().unwrap(),
                "--test-worker",
                "hold",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("restart symphony service");
        guard.track_child(svc);
        wait_for_service_ready(&state_dir);

        // Repeat cancel via real CLI on both tasks during each restart!
        for tid in [&task_turn_race.id, &task_retry_race.id] {
            let cancel_cli = run_cli(
                &state_dir,
                &[
                    "task",
                    "cancel",
                    tid.as_str(),
                    "--reason",
                    "repeat-after-restart",
                    "--json",
                ],
            );
            assert!(
                cancel_cli.status.success(),
                "restart {restart_round}: repeat cancel CLI failed: {}",
                String::from_utf8_lossy(&cancel_cli.stderr)
            );
            let view: serde_json::Value = serde_json::from_slice(&cancel_cli.stdout).unwrap();
            assert_eq!(view["journal_state"], "Canceled");
            assert_eq!(view["task"]["state"], "Canceled");
        }

        // Verify ZERO active workers launched across restarts!
        let st = run_cli(&state_dir, &["status", "--json"]);
        assert!(st.status.success());
        let st_json: serde_json::Value = serde_json::from_slice(&st.stdout).unwrap();
        assert_eq!(
            st_json["active_workers"].as_array().unwrap().len(),
            0,
            "restart {restart_round}: zero extra workers may launch for canceled tasks"
        );

        let stop = run_cli(&state_dir, &["stop", "--json"]);
        assert!(stop.status.success());
        let _ = guard.children.last_mut().unwrap().wait();
    }

    // Verify worktrees and untracked files were NEVER deleted across cancel + 2 restarts!
    assert!(
        wt_turn_race.join("preserve-on-cancel.txt").is_file(),
        "worktree for turn-race task must survive cancel and 2 restarts"
    );
    assert!(
        wt_root
            .join(task_retry_race.id.as_str())
            .join("preserve-on-cancel.txt")
            .is_file(),
        "worktree for retry-race task must survive cancel and 2 restarts"
    );
}
