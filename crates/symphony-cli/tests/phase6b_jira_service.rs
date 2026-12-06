#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const SCRIPTED_SERVER: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/e_codex_stdio.py");
const FAKE_EMAIL: &str = "jira-fixture-bot@example.invalid";
const FAKE_TOKEN: &str = "ATATT3x_FAKE_INTEGRATION_SECRET_TOKEN_0001";

fn symphony_bin() -> &'static str {
    env!("CARGO_BIN_EXE_symphony")
}

fn short_tempdir() -> TempDir {
    let tmp_dir = Path::new("/tmp");
    if tmp_dir.is_dir()
        && let Ok(td) = tempfile::Builder::new().prefix("sj-").tempdir_in(tmp_dir)
    {
        return td;
    }
    tempfile::tempdir().expect("tempdir")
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
    fs::write(repo.join("README.md"), "# Jira Fixture Repo\n").unwrap();
    git_cmd(&repo, &["add", "README.md"]);
    git_cmd(&repo, &["commit", "-q", "-m", "initial commit"]);
    let head = git_cmd(&repo, &["rev-parse", "HEAD"]);
    (repo, head)
}

fn run_cli(state_dir: &Path, args: &[&str]) -> std::process::Output {
    // Run outside any Git repo: WORKFLOW.md (which decides the tracker kind) is then absent, so
    // the Jira service's persisted tracker state applies instead of this source tree's workflow.
    Command::new(symphony_bin())
        .current_dir(state_dir.parent().unwrap())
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
        thread::sleep(Duration::from_millis(50));
    }
    panic!("symphony service did not become ready within 10s");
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
            .env("TEST_JIRA_EMAIL", FAKE_EMAIL)
            .env("TEST_JIRA_API_TOKEN", FAKE_TOKEN)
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

#[derive(Debug, Clone)]
struct JiraIssueFixture {
    id: String,
    key: String,
    summary: String,
    status_name: String,
    status_cat: String,
    updated: String,
}

impl JiraIssueFixture {
    fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "key": self.key,
            "fields": {
                "summary": self.summary,
                "description": {
                    "type": "doc",
                    "version": 1,
                    "content": [{
                        "type": "paragraph",
                        "content": [{ "type": "text", "text": format!("Work on {}", self.key) }]
                    }]
                },
                "status": {
                    "name": self.status_name,
                    "statusCategory": { "key": self.status_cat }
                },
                "priority": { "name": "High" },
                "labels": ["symphony"],
                "issuelinks": [],
                "created": "2026-12-01T10:00:00.000+0000",
                "updated": self.updated
            }
        })
    }
}

struct SharedJiraState {
    issues: BTreeMap<String, JiraIssueFixture>,
    fail_bulkfetch_500: bool,
    bulkfetch_failures_served: u32,
}

async fn spawn_jira_fixture() -> (
    String,
    Arc<Mutex<SharedJiraState>>,
    tokio::task::JoinHandle<()>,
) {
    let state = Arc::new(Mutex::new(SharedJiraState {
        issues: BTreeMap::new(),
        fail_bulkfetch_500: false,
        bulkfetch_failures_served: 0,
    }));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind jira fixture");
    let addr = listener.local_addr().unwrap();
    let state_clone = state.clone();

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let state = state_clone.clone();
            tokio::spawn(async move {
                let Some((method, path, body)) = read_http(&mut stream).await else {
                    return;
                };
                let (status, reason, resp_body) = if method == "POST"
                    && path == "/rest/api/3/search/jql"
                {
                    let guard = state.lock().unwrap();
                    let issues: Vec<Value> = guard
                        .issues
                        .values()
                        .filter(|i| i.status_cat != "done")
                        .map(JiraIssueFixture::to_json)
                        .collect();
                    (
                        200,
                        "OK",
                        json!({ "issues": issues, "isLast": true }).to_string(),
                    )
                } else if method == "POST" && path == "/rest/api/3/issue/bulkfetch" {
                    let mut guard = state.lock().unwrap();
                    if guard.fail_bulkfetch_500 {
                        guard.bulkfetch_failures_served += 1;
                        (
                            500,
                            "Internal Server Error",
                            format!(
                                "transient jira outage echoing {FAKE_EMAIL} api_token={FAKE_TOKEN}"
                            ),
                        )
                    } else {
                        let parsed: Value = serde_json::from_str(&body).unwrap_or_default();
                        let requested: Vec<String> = parsed["issueIdsOrKeys"]
                            .as_array()
                            .map(|arr| {
                                arr.iter()
                                    .filter_map(|v| v.as_str().map(str::to_owned))
                                    .collect()
                            })
                            .unwrap_or_default();
                        let issues: Vec<Value> = requested
                            .into_iter()
                            .filter_map(|id| guard.issues.get(&id).map(JiraIssueFixture::to_json))
                            .collect();
                        (200, "OK", json!({ "issues": issues }).to_string())
                    }
                } else {
                    (404, "Not Found", "not found".to_owned())
                };

                let raw = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = stream.write_all(raw.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });

    (format!("http://{addr}"), state, handle)
}

async fn read_http(stream: &mut tokio::net::TcpStream) -> Option<(String, String, String)> {
    let mut buf = Vec::new();
    let mut temp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut temp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&temp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end - 4]);
    let mut lines = head.lines();
    let req_line = lines.next()?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next()?.to_owned();
    let path = parts.next()?.to_owned();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((k, v)) = line.split_once(':')
            && k.trim().eq_ignore_ascii_case("content-length")
        {
            content_length = v.trim().parse().unwrap_or(0);
        }
    }
    while buf.len() < header_end + content_length {
        let n = stream.read(&mut temp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&temp[..n]);
    }
    let body =
        String::from_utf8_lossy(&buf[header_end..(header_end + content_length).min(buf.len())])
            .into_owned();
    Some((method, path, body))
}

fn write_jira_workflow(
    path: &Path,
    jira_base_url: &str,
    worktrees_root: &Path,
    base_sha: &str,
    control_dir: &Path,
    canonical_repo: &Path,
    poll_interval_seconds: u64,
) {
    let content = format!(
        r#"---
tracker:
  kind: jira
  required_labels: [symphony]
  base_url: {jira_base_url}
  project: ENG
  email_env: TEST_JIRA_EMAIL
  api_token_env: TEST_JIRA_API_TOKEN
  canceled_statuses: [Canceled, "Won't Do"]
  max_retries: 1
  retry_base_backoff_ms: 25
  retry_max_backoff_ms: 50

workspace:
  root: {}
  base_ref: {base_sha}

polling:
  interval_seconds: {poll_interval_seconds}

agent:
  max_concurrent_agents: 1
  max_turns: 4
  max_task_turns: 4
  max_failure_retries: 2
  retry_base_backoff_seconds: 1
  retry_max_backoff_seconds: 5
  inactivity_timeout_seconds: 60
  task_timeout_seconds: 120

codex:
  command:
    - python3
    - {SCRIPTED_SERVER}
    - stall
    - {}
    - {}
  account_class: chatgpt
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree

verification:
  commands:
    - [/usr/bin/true]
  timeout_seconds: 30
---
Work on Jira issue {{{{ issue.identifier }}}} ({{{{ issue.id }}}}): {{{{ issue.title }}}}.
"#,
        worktrees_root.display(),
        control_dir.display(),
        canonical_repo.display(),
    );
    fs::write(path, content).expect("write jira workflow");
}

fn wait_until<F>(timeout: Duration, label: &str, mut predicate: F) -> Value
where
    F: FnMut() -> Option<Value>,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(val) = predicate() {
            return val;
        }
        thread::sleep(Duration::from_millis(75));
    }
    panic!("timed out waiting for: {label}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jira_service_transient_refresh_failure_preserves_worker_and_terminal_stops_with_retention()
{
    let tmp = short_tempdir();
    let (repo, head) = init_disposable_repo(tmp.path());
    let canonical_repo = fs::canonicalize(&repo).unwrap();
    let state_dir = tmp.path().join("state");
    let worktrees_root = tmp.path().join("wt");
    let control_dir = tmp.path().join("ctl");
    fs::create_dir_all(&worktrees_root).unwrap();
    fs::create_dir_all(&control_dir).unwrap();

    let (jira_url, jira_state, server_handle) = spawn_jira_fixture().await;

    let workflow_path = tmp.path().join("WORKFLOW.jira.md");
    write_jira_workflow(
        &workflow_path,
        &jira_url,
        &worktrees_root,
        &head,
        &control_dir,
        &canonical_repo,
        1,
    );

    // 1. Preflight validates valid Jira workflow without needing auth env vars set.
    let preflight_out = Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
        .args(["preflight", "--workflow"])
        .arg(&workflow_path)
        .arg("--json")
        .output()
        .expect("preflight");
    assert!(
        preflight_out.status.success(),
        "preflight failed: {}",
        String::from_utf8_lossy(&preflight_out.stderr)
    );
    let preflight_json: Value = serde_json::from_slice(&preflight_out.stdout).unwrap();
    assert_eq!(preflight_json["status"], "config_ok");
    assert_eq!(preflight_json["tracker"], "jira");

    // Seed first Open Jira issue before service start.
    jira_state.lock().unwrap().issues.insert(
        "10042".to_owned(),
        JiraIssueFixture {
            id: "10042".to_owned(),
            key: "ENG-42".to_owned(),
            summary: "Fix Jira scheduler reconciliation".to_owned(),
            status_name: "In Progress".to_owned(),
            status_cat: "indeterminate".to_owned(),
            updated: "2026-12-04T10:00:00.000+0000".to_owned(),
        },
    );

    let mut svc = ServiceGuard::spawn(&repo, &state_dir, &workflow_path);

    // 2. Wait for ENG-42 (id 10042) to be dispatched and actively Running.
    let _running_status = wait_until(Duration::from_secs(15), "10042 active worker", || {
        let st = run_cli_json(&state_dir, &["status", "--json"]);
        let active = st["active_workers"].as_array()?;
        active.iter().any(|w| w["task_id"] == "10042").then_some(st)
    });

    // 3. Inject transient 500 failure on bulkfetch (`by_ids`).
    jira_state.lock().unwrap().fail_bulkfetch_500 = true;

    // Wait for at least two failed refresh polls and confirm worker stays alive.
    let err_status = wait_until(
        Duration::from_secs(10),
        "transient refresh error recorded while worker stays running",
        || {
            let failures = jira_state.lock().unwrap().bulkfetch_failures_served;
            if failures < 2 {
                return None;
            }
            let st = run_cli_json(&state_dir, &["status", "--json"]);
            st["last_refresh_error"].is_string().then_some(st)
        },
    );
    let refresh_err = err_status["last_refresh_error"].as_str().unwrap();
    assert!(
        !refresh_err.contains(FAKE_EMAIL) && !refresh_err.contains(FAKE_TOKEN),
        "refresh error leaked credentials: {refresh_err}"
    );
    assert!(
        err_status["active_workers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["task_id"] == "10042"),
        "transient by_ids failure must keep running task alive: {err_status}"
    );

    // 4. Local-only mutations must refuse clearly while Jira is active; read-only views keep working.
    for cmd_args in [
        &["task", "add", "--title", "Not allowed"][..],
        &["task", "priority", "10042", "1"][..],
        &["task", "done", "10042"][..],
    ] {
        let out = run_cli(&state_dir, cmd_args);
        assert!(
            !out.status.success(),
            "local-only command {:?} should fail on jira tracker",
            cmd_args
        );
        let stderr = String::from_utf8_lossy(&out.stderr).to_lowercase();
        assert!(
            stderr.contains("read-only") || stderr.contains("local tracker"),
            "unexpected error for {:?}: {stderr}",
            cmd_args
        );
    }

    let list_json = run_cli_json(&state_dir, &["task", "list", "--json"]);
    assert!(
        list_json["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["task"]["id"] == "10042" && t["task"]["identifier"] == "ENG-42")
    );
    let show_json = run_cli_json(&state_dir, &["task", "show", "ENG-42", "--json"]);
    assert_eq!(show_json["task"]["id"], "10042");
    let logs_json = run_cli_json(&state_dir, &["logs", "ENG-42", "--json"]);
    assert_eq!(logs_json["task_id"], "10042");

    // 5. Validate live workflow reload accepts `kind: jira` (non-expanding poll interval edit).
    write_jira_workflow(
        &workflow_path,
        &jira_url,
        &worktrees_root,
        &head,
        &control_dir,
        &canonical_repo,
        2,
    );
    let reloaded = wait_until(Duration::from_secs(5), "jira workflow reload", || {
        let st = run_cli_json(&state_dir, &["status", "--json"]);
        st["last_reload_at"].is_string().then_some(st)
    });
    assert!(
        reloaded["last_reload_error"].is_null(),
        "jira reload should succeed: {reloaded}"
    );

    // 6. Recover Jira and transition ENG-42 to Done -> worker stops and unreviewed worktree is retained.
    {
        let mut guard = jira_state.lock().unwrap();
        guard.fail_bulkfetch_500 = false;
        let issue = guard.issues.get_mut("10042").unwrap();
        issue.status_name = "Done".to_owned();
        issue.status_cat = "done".to_owned();
        issue.updated = "2026-12-04T10:05:00.000+0000".to_owned();
    }

    let done_task = wait_until(
        Duration::from_secs(15),
        "10042 stopped and journal Done",
        || {
            let st = run_cli_json(&state_dir, &["status", "--json"]);
            if !st["active_workers"].as_array().unwrap().is_empty() {
                return None;
            }
            let tv = run_cli_json(&state_dir, &["task", "show", "10042", "--json"]);
            (tv["journal_state"] == "Done").then_some(tv)
        },
    );
    let wt_10042 = PathBuf::from(
        done_task["journal"]["worktree_path"]
            .as_str()
            .expect("worktree path recorded"),
    );
    assert!(
        wt_10042.is_dir(),
        "unreviewed externally-Done worktree must be retained at {}",
        wt_10042.display()
    );

    // 7. Add a second Open Jira issue ENG-43 (id 10043) and transition it to Canceled ("Won't Do").
    jira_state.lock().unwrap().issues.insert(
        "10043".to_owned(),
        JiraIssueFixture {
            id: "10043".to_owned(),
            key: "ENG-43".to_owned(),
            summary: "Canceled mid-flight".to_owned(),
            status_name: "To Do".to_owned(),
            status_cat: "new".to_owned(),
            updated: "2026-12-04T10:06:00.000+0000".to_owned(),
        },
    );

    let _running_43 = wait_until(Duration::from_secs(15), "10043 active worker", || {
        let st = run_cli_json(&state_dir, &["status", "--json"]);
        st["active_workers"]
            .as_array()?
            .iter()
            .any(|w| w["task_id"] == "10043")
            .then_some(st)
    });

    {
        let mut guard = jira_state.lock().unwrap();
        let issue = guard.issues.get_mut("10043").unwrap();
        issue.status_name = "Won't Do".to_owned();
        issue.status_cat = "done".to_owned();
        issue.updated = "2026-12-04T10:07:00.000+0000".to_owned();
    }

    let canceled_task = wait_until(
        Duration::from_secs(15),
        "10043 stopped and journal Canceled",
        || {
            let st = run_cli_json(&state_dir, &["status", "--json"]);
            if !st["active_workers"].as_array().unwrap().is_empty() {
                return None;
            }
            let tv = run_cli_json(&state_dir, &["task", "show", "10043", "--json"]);
            (tv["journal_state"] == "Canceled").then_some(tv)
        },
    );
    let wt_10043 = PathBuf::from(
        canceled_task["journal"]["worktree_path"]
            .as_str()
            .expect("worktree path recorded"),
    );
    assert!(
        wt_10043.is_dir(),
        "externally-Canceled worktree must be retained at {}",
        wt_10043.display()
    );

    // 8. Stop service cleanly and confirm offline journal views work while offline mutations refuse.
    svc.stop_cleanly();

    let offline_status = run_cli_json(&state_dir, &["status", "--json"]);
    assert_eq!(offline_status["service_running"], false);
    assert_eq!(offline_status["counts"]["done"], 1);
    assert_eq!(offline_status["counts"]["canceled"], 1);

    let offline_list = run_cli_json(&state_dir, &["task", "list", "--json"]);
    assert_eq!(offline_list["tasks"].as_array().unwrap().len(), 2);

    let offline_show = run_cli_json(&state_dir, &["task", "show", "10042", "--json"]);
    assert_eq!(offline_show["journal_state"], "Done");

    let offline_logs = run_cli_json(&state_dir, &["logs", "10042", "--json"]);
    assert_eq!(offline_logs["task_id"], "10042");

    let offline_add = run_cli(&state_dir, &["task", "add", "--title", "Still refused"]);
    assert!(!offline_add.status.success());
    let stderr = String::from_utf8_lossy(&offline_add.stderr).to_lowercase();
    assert!(
        stderr.contains("read-only") || stderr.contains("local tracker"),
        "offline task add stderr: {stderr}"
    );

    server_handle.abort();
}
