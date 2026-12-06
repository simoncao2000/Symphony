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
        && let Ok(td) = tempfile::Builder::new().prefix("se5-").tempdir_in(tmp_dir)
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

    fn pid(&self) -> u32 {
        self.child.as_ref().expect("service running").id()
    }

    fn stop_cleanly(&mut self) {
        let out = run_cli(&self.state_dir, &["stop", "--json"]);
        assert!(
            out.status.success(),
            "stop failed: {}",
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

fn git_cmd(repo: &Path, args: &[&str]) {
    let out = Command::new("/usr/bin/git")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "user.name=Symphony E5",
            "-c",
            "user.email=e5@example.invalid",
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
        "cli {:?} failed: stderr={}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("parse cli json")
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

#[derive(Debug, Clone)]
struct ProcessSample {
    poll_count: u64,
    cpu_percent: f64,
    rss_kib: u64,
    open_fds: usize,
    child_count: usize,
}

fn sample_process(pid: u32, poll_count: u64) -> ProcessSample {
    let ps_out = Command::new("/bin/ps")
        .args(["-o", "%cpu=,rss=", "-p", &pid.to_string()])
        .output()
        .expect("run ps");
    assert!(ps_out.status.success(), "ps failed");
    let ps_str = String::from_utf8_lossy(&ps_out.stdout);
    let mut parts = ps_str.split_whitespace();
    let cpu_percent = parts
        .next()
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);
    let rss_kib = parts
        .next()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);

    let lsof_out = Command::new("/usr/sbin/lsof")
        .args(["-nP", "-Fn", "-p", &pid.to_string()])
        .output()
        .expect("run lsof");
    let open_fds = String::from_utf8_lossy(&lsof_out.stdout)
        .lines()
        .filter(|line| {
            line.starts_with('f') && line[1..].chars().next().is_some_and(|c| c.is_ascii_digit())
        })
        .count();

    let pgrep_out = Command::new("/usr/bin/pgrep")
        .args(["-P", &pid.to_string()])
        .output()
        .expect("run pgrep");
    let child_count = if pgrep_out.status.success() {
        String::from_utf8_lossy(&pgrep_out.stdout)
            .lines()
            .filter(|l| !l.trim().is_empty())
            .count()
    } else {
        0
    };

    ProcessSample {
        poll_count,
        cpu_percent,
        rss_kib,
        open_fds,
        child_count,
    }
}

#[test]
fn e5_m1_idle_resource_measurements_and_twenty_task_cycles() {
    let tmp = short_tempdir();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    git_cmd(&repo, &["init", "-q", "-b", "main"]);
    fs::write(repo.join("README.md"), "# E5 Repo\n").unwrap();
    git_cmd(&repo, &["add", "README.md"]);
    git_cmd(&repo, &["commit", "-q", "-m", "init"]);

    let state_dir = tmp.path().join("state");
    let wt_dir = tmp.path().join("wt");
    let ctl_dir = tmp.path().join("ctl");
    let python = fs::canonicalize("/usr/bin/python3").expect("python3");
    let wf_path = tmp.path().join("WORKFLOW.md");
    let wf_content = format!(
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
  max_concurrent_agents: 1
  max_concurrent_agents_by_state:
    Open: 1
  max_turns: 2
  max_task_turns: 4
  max_failure_retries: 1
  retry_base_backoff_seconds: 1
  retry_max_backoff_seconds: 5
  inactivity_timeout_seconds: 30
  task_timeout_seconds: 300
codex:
  command:
    - {}
    - {}
    - fast_cycle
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
  timeout_seconds: 15
---
E5 Task {{{{ issue.identifier }}}}: {{{{ issue.title }}}}
"#,
        wt_dir.display(),
        python.display(),
        SCRIPTED_SERVER,
        ctl_dir.display(),
        python.display(),
    );
    fs::write(&wf_path, wf_content).unwrap();

    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &wf_path);
    let pid = svc.pid();

    // Wait for first post-startup idle poll (poll_count >= 2) and collect 10 consecutive idle poll samples.
    let mut samples: Vec<ProcessSample> = Vec::with_capacity(10);
    let mut target_poll = 2u64;
    let deadline = Instant::now() + Duration::from_secs(30);
    while samples.len() < 10 && Instant::now() < deadline {
        let st = run_cli_json(&state_dir, &["status", "--json"]);
        let pc = st["poll_count"].as_u64().unwrap_or(0);
        if pc >= target_poll {
            let s = sample_process(pid, pc);
            assert_eq!(
                s.child_count, 0,
                "idle service must have 0 child/agent processes at poll {pc}"
            );
            assert_eq!(
                st["active_workers"].as_array().unwrap().len(),
                0,
                "idle service must have 0 active workers"
            );
            samples.push(s);
            target_poll = pc + 1;
        } else {
            thread::sleep(Duration::from_millis(80));
        }
    }
    assert_eq!(samples.len(), 10, "failed to collect 10 idle poll samples");

    let first = &samples[0];
    let last = &samples[samples.len() - 1];
    println!(
        "E5_IDLE_FIRST: poll={} cpu={:.1}% rss_kib={} open_fds={} children={}",
        first.poll_count, first.cpu_percent, first.rss_kib, first.open_fds, first.child_count
    );
    println!(
        "E5_IDLE_LAST:  poll={} cpu={:.1}% rss_kib={} open_fds={} children={}",
        last.poll_count, last.cpu_percent, last.rss_kib, last.open_fds, last.child_count
    );

    assert_eq!(first.child_count, 0);
    assert_eq!(last.child_count, 0);
    assert!(
        last.open_fds <= first.open_fds,
        "per-poll FD leak detected: first_fds={} last_fds={}",
        first.open_fds,
        last.open_fds
    );

    // Run 20 simulated task cycles end-to-end through the real CLI.
    for i in 1..=20 {
        let key = format!("e5-cycle-{i:02}");
        let title = format!("Cycle task {i}");
        let added = run_cli_json(
            &state_dir,
            &["task", "add", "--id", &key, "--title", &title, "--json"],
        );
        let tid = added["task"]["id"].as_str().unwrap().to_owned();

        let cycle_deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let show = run_cli_json(&state_dir, &["task", "show", &tid, "--json"]);
            if show["journal_state"] == "HumanReview" {
                break;
            }
            assert!(
                Instant::now() < cycle_deadline,
                "cycle {i} did not reach HumanReview; last={show}"
            );
            thread::sleep(Duration::from_millis(30));
        }
        let done = run_cli_json(&state_dir, &["task", "done", &tid, "--json"]);
        assert_eq!(done["journal_state"], "Done");
    }

    // Confirm worker count returns to 0 and log retention is strictly bounded.
    thread::sleep(Duration::from_millis(200));
    let post_status = run_cli_json(&state_dir, &["status", "--json"]);
    let post_sample = sample_process(pid, post_status["poll_count"].as_u64().unwrap_or(0));
    assert_eq!(post_status["active_workers"].as_array().unwrap().len(), 0);
    assert_eq!(post_status["counts"]["done"], 20);
    assert_eq!(
        post_sample.child_count, 0,
        "child/agent process count must return to 0 after 20 task cycles"
    );

    let logs_dir = state_dir.join("logs");
    let mut log_files = 0usize;
    let mut log_total_bytes = 0u64;
    if let Ok(entries) = fs::read_dir(&logs_dir) {
        for entry in entries.flatten() {
            if let Ok(meta) = entry.metadata()
                && meta.is_file()
            {
                log_files += 1;
                log_total_bytes += meta.len();
            }
        }
    }
    println!(
        "E5_POST_20_CYCLES: cpu={:.1}% rss_kib={} open_fds={} children={} log_files={} log_total_bytes={}",
        post_sample.cpu_percent,
        post_sample.rss_kib,
        post_sample.open_fds,
        post_sample.child_count,
        log_files,
        log_total_bytes
    );

    assert!(
        (1..=4).contains(&log_files),
        "expected bounded rotated log files (1..=4), got {log_files}"
    );
    // Max bounded retention is 4 files * 64 KiB + small slack for final line before rotation.
    assert!(
        log_total_bytes <= 4 * 64 * 1024 + 8192,
        "log retention exceeded bound: {log_total_bytes} bytes"
    );

    svc.stop_cleanly();
}
