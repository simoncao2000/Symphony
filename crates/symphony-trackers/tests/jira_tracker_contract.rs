#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use symphony_core::{
    Dispatchability, TaskId, Tracker, TrackerConfig, TrackerError, TrackerKind, TrackerState,
    Workflow,
};
use symphony_trackers::{
    JIRA_TRACKER_ID, JiraTracker, JiraTrackerConfig, SleepFn, validate_tracker_config,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: String,
}

#[derive(Debug, Clone)]
enum FixtureAction {
    Response {
        status: u16,
        reason: &'static str,
        headers: Vec<(String, String)>,
        body: String,
    },
    DropConnection,
}

impl FixtureAction {
    fn json(status: u16, body: Value) -> Self {
        Self::Response {
            status,
            reason: status_reason(status),
            headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
            body: body.to_string(),
        }
    }

    fn text(status: u16, headers: Vec<(&str, &str)>, body: impl Into<String>) -> Self {
        Self::Response {
            status,
            reason: status_reason(status),
            headers: headers
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect(),
            body: body.into(),
        }
    }
}

fn status_reason(code: u16) -> &'static str {
    match code {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

type HandlerFn = Arc<dyn Fn(&RecordedRequest) -> FixtureAction + Send + Sync>;

struct MockJiraServer {
    base_url: String,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    handle: tokio::task::JoinHandle<()>,
}

impl MockJiraServer {
    async fn start(handler: HandlerFn) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback listener");
        let addr = listener.local_addr().expect("local addr");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let reqs_clone = requests.clone();

        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let handler = handler.clone();
                let reqs_clone = reqs_clone.clone();
                tokio::spawn(async move {
                    if let Some(req) = read_http_request(&mut stream).await {
                        reqs_clone.lock().unwrap().push(req.clone());
                        match handler(&req) {
                            FixtureAction::DropConnection => {
                                drop(stream);
                            }
                            FixtureAction::Response {
                                status,
                                reason,
                                headers,
                                body,
                            } => {
                                let mut raw = format!(
                                    "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n",
                                    body.len()
                                );
                                for (k, v) in headers {
                                    raw.push_str(&format!("{k}: {v}\r\n"));
                                }
                                raw.push_str("\r\n");
                                raw.push_str(&body);
                                let _ = stream.write_all(raw.as_bytes()).await;
                                let _ = stream.shutdown().await;
                            }
                        }
                    }
                });
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            requests,
            handle,
        }
    }

    async fn start_sequence(actions: Vec<FixtureAction>) -> Self {
        let queue = Arc::new(Mutex::new(VecDeque::from(actions)));
        Self::start(Arc::new(move |_| {
            queue.lock().unwrap().pop_front().unwrap_or_else(|| {
                FixtureAction::text(500, vec![], "unexpected extra request in fixture sequence")
            })
        }))
        .await
    }

    fn recorded(&self) -> Vec<RecordedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for MockJiraServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Option<RecordedRequest> {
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

    let mut headers = BTreeMap::new();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_owned();
            if key == "content-length" {
                content_length = val.parse().unwrap_or(0);
            }
            headers.insert(key, val);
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

    Some(RecordedRequest {
        method,
        path,
        headers,
        body,
    })
}

fn recording_sleeper() -> (SleepFn, Arc<Mutex<Vec<Duration>>>) {
    let sleeps = Arc::new(Mutex::new(Vec::new()));
    let sleeps_clone = sleeps.clone();
    let sleeper: SleepFn = Arc::new(move |d| {
        sleeps_clone.lock().unwrap().push(d);
        Box::pin(async {})
    });
    (sleeper, sleeps)
}

fn jira_config(base_url: &str) -> JiraTrackerConfig {
    let mut settings = BTreeMap::new();
    settings.insert("base_url".to_owned(), json!(base_url));
    settings.insert("project".to_owned(), json!("ENG"));
    settings.insert("email_env".to_owned(), json!("FAKE_JIRA_EMAIL"));
    settings.insert("api_token_env".to_owned(), json!("FAKE_JIRA_API_TOKEN"));
    settings.insert("max_results_per_page".to_owned(), json!(2));
    settings.insert("max_retries".to_owned(), json!(3));
    settings.insert("retry_base_backoff_ms".to_owned(), json!(100));
    settings.insert("retry_max_backoff_ms".to_owned(), json!(5000));
    let tracker_cfg = TrackerConfig {
        kind: TrackerKind::Jira,
        required_labels: Vec::new(),
        settings,
    };
    JiraTrackerConfig::from_tracker_config(&tracker_cfg).expect("valid jira config")
}

fn sample_issue(
    id: &str,
    key: &str,
    summary: &str,
    status: (&str, &str),
    priority: Option<&str>,
    labels: &[&str],
    updated: &str,
) -> Value {
    let (status_name, status_cat) = status;
    json!({
        "id": id,
        "key": key,
        "fields": {
            "summary": summary,
            "description": {
                "type": "doc",
                "version": 1,
                "content": [
                    {
                        "type": "paragraph",
                        "content": [
                            { "type": "text", "text": format!("Body for {key}") }
                        ]
                    }
                ]
            },
            "status": {
                "name": status_name,
                "statusCategory": { "key": status_cat, "name": status_cat }
            },
            "priority": priority.map(|name| json!({ "name": name })),
            "labels": labels,
            "issuelinks": [],
            "created": "2026-12-01T10:00:00.000+0000",
            "updated": updated
        }
    })
}

#[tokio::test]
async fn a_multi_page_pagination_empty_page_and_field_normalization() {
    let server = MockJiraServer::start_sequence(vec![
        FixtureAction::json(
            200,
            json!({
                "issues": [
                    sample_issue(
                        "10001",
                        "ENG-1",
                        "First issue",
                        ("In Progress", "indeterminate"),
                        Some("High"),
                        &["backend", "symphony", "backend"],
                        "2026-12-02T12:00:00.250+0000",
                    ),
                    sample_issue(
                        "10002",
                        "ENG-2",
                        "Second issue",
                        ("To Do", "new"),
                        Some("Medium"),
                        &["symphony"],
                        "2026-12-02T13:00:00.000-0600",
                    )
                ],
                "nextPageToken": "tok-page-2",
                "isLast": false
            }),
        ),
        // Empty middle page must be tolerated when isLast == false and nextPageToken is present.
        FixtureAction::json(
            200,
            json!({
                "issues": [],
                "nextPageToken": "tok-page-3",
                "isLast": false
            }),
        ),
        FixtureAction::json(
            200,
            json!({
                "issues": [
                    sample_issue(
                        "10003",
                        "ENG-3",
                        "Third issue",
                        ("Backlog", "new"),
                        None,
                        &[],
                        "2026-12-03T08:00:00Z",
                    ),
                    sample_issue(
                        "10004",
                        "ENG-4",
                        "Already canceled",
                        ("Won't Do", "done"),
                        Some("Low"),
                        &[],
                        "2026-12-03T09:00:00Z",
                    )
                ],
                "isLast": true
            }),
        ),
    ])
    .await;

    let (sleeper, _) = recording_sleeper();
    let tracker = JiraTracker::with_credentials_and_sleeper(
        jira_config(&server.base_url),
        "fake-user@example.invalid",
        "fake-token-12345",
        sleeper,
    )
    .expect("construct jira tracker");

    assert_eq!(tracker.tracker_id().as_str(), JIRA_TRACKER_ID);
    assert!(tracker.local_tx_hook().is_none());

    let tasks = tracker
        .by_states(&[TrackerState::Open])
        .await
        .expect("by_states open");

    // Page 3 had a Done/Canceled issue which must be filtered out for Open query.
    assert_eq!(tasks.len(), 3);
    assert_eq!(tasks[0].id.as_str(), "10001");
    assert_eq!(tasks[0].identifier, "ENG-1");
    assert_eq!(tasks[0].title, "First issue");
    assert_eq!(tasks[0].description.as_deref(), Some("Body for ENG-1"));
    assert_eq!(tasks[0].state, TrackerState::Open);
    assert_eq!(tasks[0].priority, Some(2));
    assert_eq!(tasks[0].labels, vec!["backend", "symphony"]);
    assert!(tasks[0].revision > 0);
    assert_eq!(tasks[0].dispatchability, Dispatchability::Eligible);

    assert_eq!(tasks[1].id.as_str(), "10002");
    assert!(tasks[1].updated_at.is_some());
    assert_eq!(tasks[2].id.as_str(), "10003");
    assert_eq!(tasks[2].priority, None);

    // Verify all 3 pages hit POST /rest/api/3/search/jql with nextPageToken and explicit fields.
    let reqs = server.recorded();
    assert_eq!(reqs.len(), 3);
    for (idx, req) in reqs.iter().enumerate() {
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/rest/api/3/search/jql");
        assert!(
            req.headers
                .get("authorization")
                .is_some_and(|h| h.starts_with("Basic "))
        );
        let parsed: Value = serde_json::from_str(&req.body).expect("json body");
        assert!(parsed["jql"].as_str().unwrap().contains("project = ENG"));
        assert!(
            parsed["jql"]
                .as_str()
                .unwrap()
                .contains("statusCategory != Done")
        );
        assert_eq!(parsed["maxResults"], 2);
        assert_eq!(
            parsed["fields"],
            json!([
                "summary",
                "status",
                "priority",
                "labels",
                "issuelinks",
                "updated",
                "created",
                "description"
            ])
        );
        match idx {
            0 => assert!(parsed.get("nextPageToken").is_none()),
            1 => assert_eq!(parsed["nextPageToken"], "tok-page-2"),
            2 => assert_eq!(parsed["nextPageToken"], "tok-page-3"),
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn b_duplicate_records_across_pages_produce_one_task_id() {
    let server = MockJiraServer::start_sequence(vec![
        FixtureAction::json(
            200,
            json!({
                "issues": [
                    sample_issue(
                        "20001",
                        "OLD-1",
                        "Original title",
                        ("To Do", "new"),
                        Some("High"),
                        &["a"],
                        "2026-12-01T10:00:00Z",
                    ),
                    sample_issue(
                        "20002",
                        "ENG-2",
                        "Second",
                        ("To Do", "new"),
                        Some("Low"),
                        &[],
                        "2026-12-01T11:00:00Z",
                    )
                ],
                "nextPageToken": "p2",
                "isLast": false
            }),
        ),
        FixtureAction::json(
            200,
            json!({
                "issues": [
                    // Same immutable ID 20001 repeated on page 2 after a project move (new key ENG-1)
                    sample_issue(
                        "20001",
                        "ENG-1",
                        "Updated title",
                        ("In Progress", "indeterminate"),
                        Some("Highest"),
                        &["a"],
                        "2026-12-02T10:00:00Z",
                    )
                ],
                "isLast": true
            }),
        ),
    ])
    .await;

    let (sleeper, _) = recording_sleeper();
    let tracker = JiraTracker::with_credentials_and_sleeper(
        jira_config(&server.base_url),
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    let tasks = tracker.by_states(&[TrackerState::Open]).await.unwrap();
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[0].id.as_str(), "20001");
    assert_eq!(tasks[0].identifier, "ENG-1");
    assert_eq!(tasks[0].title, "Updated title");
    assert_eq!(tasks[0].priority, Some(1));
    assert_eq!(tasks[1].id.as_str(), "20002");
}

#[tokio::test]
async fn c_priority_mapping_defaults_and_override() {
    let server = MockJiraServer::start_sequence(vec![FixtureAction::json(
        200,
        json!({
            "issues": [
                sample_issue("30001", "ENG-1", "p1", ("To Do", "new"), Some("Highest"), &[], "2026-12-01T00:00:00Z"),
                sample_issue("30002", "ENG-2", "p2", ("To Do", "new"), Some("High"), &[], "2026-12-01T00:00:00Z"),
                sample_issue("30003", "ENG-3", "p3", ("To Do", "new"), Some("Medium"), &[], "2026-12-01T00:00:00Z"),
                sample_issue("30004", "ENG-4", "p4a", ("To Do", "new"), Some("Low"), &[], "2026-12-01T00:00:00Z"),
                sample_issue("30005", "ENG-5", "p4b", ("To Do", "new"), Some("Lowest"), &[], "2026-12-01T00:00:00Z"),
                sample_issue("30006", "ENG-6", "custom", ("To Do", "new"), Some("Blocker"), &[], "2026-12-01T00:00:00Z"),
                sample_issue("30007", "ENG-7", "unknown", ("To Do", "new"), Some("Trivial"), &[], "2026-12-01T00:00:00Z"),
                sample_issue("30008", "ENG-8", "none", ("To Do", "new"), None, &[], "2026-12-01T00:00:00Z")
            ],
            "isLast": true
        }),
    )])
    .await;

    let mut cfg = jira_config(&server.base_url);
    cfg.priority_map.insert("blocker".to_owned(), 1);

    let (sleeper, _) = recording_sleeper();
    let tracker = JiraTracker::with_credentials_and_sleeper(
        cfg,
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    let tasks = tracker.by_states(&[TrackerState::Open]).await.unwrap();
    let priorities: Vec<(&str, Option<u8>)> = tasks
        .iter()
        .map(|t| (t.identifier.as_str(), t.priority))
        .collect();
    assert_eq!(
        priorities,
        vec![
            ("ENG-1", Some(1)),
            ("ENG-2", Some(2)),
            ("ENG-3", Some(3)),
            ("ENG-4", Some(4)),
            ("ENG-5", Some(4)),
            ("ENG-6", Some(1)),
            ("ENG-7", None),
            ("ENG-8", None),
        ]
    );
}

#[tokio::test]
async fn d_blocker_dependencies_ineligible_then_eligible_when_done() {
    let make_issue_with_blocker = |blocker_status: &str, blocker_cat: &str| {
        json!({
            "id": "40001",
            "key": "ENG-10",
            "fields": {
                "summary": "Dependent work",
                "status": { "name": "To Do", "statusCategory": { "key": "new" } },
                "priority": { "name": "High" },
                "labels": ["symphony"],
                "created": "2026-12-01T00:00:00Z",
                "updated": "2026-12-01T01:00:00Z",
                "issuelinks": [
                    {
                        "type": { "name": "Blocks", "inward": "is blocked by", "outward": "blocks" },
                        "inwardIssue": {
                            "id": "40002",
                            "key": "ENG-9",
                            "fields": {
                                "summary": "Prerequisite",
                                "status": { "name": blocker_status, "statusCategory": { "key": blocker_cat } }
                            }
                        }
                    },
                    {
                        "type": { "name": "Blocks", "inward": "is blocked by", "outward": "blocks" },
                        "outwardIssue": {
                            "id": "40003",
                            "key": "ENG-11",
                            "fields": {
                                "summary": "Downstream (not a blocker)",
                                "status": { "name": "To Do", "statusCategory": { "key": "new" } }
                            }
                        }
                    },
                    {
                        "type": { "name": "Relates", "inward": "relates to", "outward": "relates to" },
                        "inwardIssue": {
                            "id": "40004",
                            "key": "ENG-12",
                            "fields": {
                                "summary": "Unrelated",
                                "status": { "name": "To Do", "statusCategory": { "key": "new" } }
                            }
                        }
                    }
                ]
            }
        })
    };

    let issue_with_stub_without_status_category = json!({
        "id": "40010",
        "key": "ENG-20",
        "fields": {
            "summary": "Blocked by minimal stub",
            "status": { "name": "To Do", "statusCategory": { "key": "new" } },
            "issuelinks": [
                {
                    "type": { "name": "Blocks", "inward": "custom inward text" },
                    "inwardIssue": {
                        "id": "40011",
                        "key": "ENG-19",
                        "fields": {
                            "summary": "Stub lacking statusCategory",
                            "status": { "name": "Done" }
                        }
                    }
                }
            ]
        }
    });

    let server = MockJiraServer::start_sequence(vec![
        FixtureAction::json(
            200,
            json!({
                "issues": [make_issue_with_blocker("In Progress", "indeterminate")],
                "isLast": true
            }),
        ),
        FixtureAction::json(
            200,
            json!({
                "issues": [make_issue_with_blocker("Done", "done")],
                "isLast": true
            }),
        ),
        FixtureAction::json(
            200,
            json!({
                "issues": [issue_with_stub_without_status_category],
                "isLast": true
            }),
        ),
    ])
    .await;

    let (sleeper, _) = recording_sleeper();
    let tracker = JiraTracker::with_credentials_and_sleeper(
        jira_config(&server.base_url),
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    // First poll: blocker ENG-9 is Open -> task is Ineligible.
    let first = tracker.by_states(&[TrackerState::Open]).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].dependencies.len(), 1);
    assert_eq!(first[0].dependencies[0].id.as_str(), "40002");
    assert_eq!(first[0].dependencies[0].identifier, "ENG-9");
    assert_eq!(first[0].dependencies[0].state, TrackerState::Open);
    assert!(!first[0].dispatchability.is_eligible());
    assert!(first[0].dispatchability.reason().unwrap().contains("ENG-9"));

    // Second poll: blocker ENG-9 is Done -> task becomes Eligible.
    let second = tracker.by_states(&[TrackerState::Open]).await.unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].dependencies[0].state, TrackerState::Done);
    assert_eq!(second[0].dispatchability, Dispatchability::Eligible);

    // Third poll: blocker stub lacks statusCategory -> treated as non-terminal (Ineligible)
    // even if localized status.name says "Done", with zero extra HTTP fetches.
    let third = tracker.by_states(&[TrackerState::Open]).await.unwrap();
    assert_eq!(third.len(), 1);
    assert_eq!(third[0].dependencies[0].state, TrackerState::Open);
    assert!(!third[0].dispatchability.is_eligible());
    assert_eq!(
        server.recorded().len(),
        3,
        "must not issue extra fetches for minimal blocker stubs"
    );
}

#[tokio::test]
async fn e_rate_limit_and_503_retry_after_then_success_and_5xx_exhaustion() {
    // 1. 429 with Retry-After (2s), then 503 with Retry-After (999s, capped at 5s), then 200.
    let rate_limit_server = MockJiraServer::start_sequence(vec![
        FixtureAction::text(429, vec![("Retry-After", "2")], "burst limit"),
        FixtureAction::text(503, vec![("Retry-After", "999")], "service maintenance"),
        FixtureAction::json(
            200,
            json!({
                "issues": [sample_issue("50001", "ENG-50", "Recovered", ("To Do", "new"), Some("High"), &[], "2026-12-01T00:00:00Z")],
                "isLast": true
            }),
        ),
    ])
    .await;

    let (sleeper, sleeps) = recording_sleeper();
    let tracker = JiraTracker::with_credentials_and_sleeper(
        jira_config(&rate_limit_server.base_url),
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    let tasks = tracker.by_states(&[TrackerState::Open]).await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].id.as_str(), "50001");
    assert_eq!(
        *sleeps.lock().unwrap(),
        vec![Duration::from_secs(2), Duration::from_secs(5)]
    );

    // 2. 5xx retry exhaustion (without Retry-After) -> Unavailable after 1 initial + 3 retries = 4 requests.
    let failing_server = MockJiraServer::start_sequence(vec![
        FixtureAction::text(503, vec![], "unavailable 1"),
        FixtureAction::text(502, vec![], "unavailable 2"),
        FixtureAction::text(500, vec![], "unavailable 3"),
        FixtureAction::text(500, vec![], "unavailable 4"),
    ])
    .await;

    let (sleeper2, sleeps2) = recording_sleeper();
    let tracker2 = JiraTracker::with_credentials_and_sleeper(
        jira_config(&failing_server.base_url),
        "fake-user@example.invalid",
        "fake-token",
        sleeper2,
    )
    .unwrap();

    let err = tracker2
        .by_states(&[TrackerState::Open])
        .await
        .expect_err("5xx exhaustion must return Unavailable");
    assert!(matches!(err, TrackerError::Unavailable { .. }), "{err:?}");
    assert_eq!(failing_server.recorded().len(), 4);
    assert_eq!(
        *sleeps2.lock().unwrap(),
        vec![
            Duration::from_millis(100),
            Duration::from_millis(200),
            Duration::from_millis(400),
        ]
    );

    // 3. 401 and 403 are never retried and map to distinct redacted reasons.
    let auth_server = MockJiraServer::start_sequence(vec![
        FixtureAction::text(401, vec![], "invalid token"),
        FixtureAction::text(403, vec![], "project restricted"),
    ])
    .await;
    let (sleeper3, sleeps3) = recording_sleeper();
    let tracker3 = JiraTracker::with_credentials_and_sleeper(
        jira_config(&auth_server.base_url),
        "fake-user@example.invalid",
        "fake-token",
        sleeper3,
    )
    .unwrap();

    let err_401 = tracker3
        .by_states(&[TrackerState::Open])
        .await
        .expect_err("401 must fail");
    assert!(
        err_401
            .to_string()
            .to_lowercase()
            .contains("authentication failed"),
        "{err_401}"
    );
    let err_403 = tracker3
        .by_states(&[TrackerState::Open])
        .await
        .expect_err("403 must fail");
    assert!(
        err_403
            .to_string()
            .to_lowercase()
            .contains("permission denied"),
        "{err_403}"
    );
    assert_eq!(
        auth_server.recorded().len(),
        2,
        "401 and 403 must not retry"
    );
    assert!(sleeps3.lock().unwrap().is_empty());
}

#[tokio::test]
async fn f_by_ids_bulkfetch_absent_omitted_batching_and_errors_unavailable() {
    // 1. Bulkfetch 200 silently omits missing/permission-hidden IDs (`60002` absent from `issues`).
    let bulk_server = MockJiraServer::start(Arc::new(|req| {
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/rest/api/3/issue/bulkfetch");
        let parsed: Value = serde_json::from_str(&req.body).expect("json body");
        let requested: Vec<String> = parsed["issueIdsOrKeys"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect();
        assert!(requested.len() <= 100);
        assert_eq!(
            parsed["fields"],
            json!([
                "summary",
                "status",
                "priority",
                "labels",
                "issuelinks",
                "updated",
                "created",
                "description"
            ])
        );
        let issues: Vec<Value> = requested
            .into_iter()
            .filter(|id| id != "60002")
            .map(|id| {
                sample_issue(
                    &id,
                    &format!("ENG-{id}"),
                    "Present",
                    ("Done", "done"),
                    Some("High"),
                    &[],
                    "2026-12-02T00:00:00Z",
                )
            })
            .collect();
        FixtureAction::json(200, json!({ "issues": issues, "issueErrors": [] }))
    }))
    .await;

    let (sleeper, _) = recording_sleeper();
    let tracker = JiraTracker::with_credentials_and_sleeper(
        jira_config(&bulk_server.base_url),
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    let refreshed = tracker
        .by_ids(&[TaskId::new("60001").unwrap(), TaskId::new("60002").unwrap()])
        .await
        .expect("absent id on 200 bulkfetch must omit, not fail");
    assert_eq!(refreshed.len(), 1);
    assert_eq!(refreshed[0].id.as_str(), "60001");
    assert_eq!(refreshed[0].state, TrackerState::Done);

    // Batch > 100 IDs splits cleanly into <= 100 chunks per bulkfetch call.
    let many_ids: Vec<TaskId> = (70001..=70105)
        .map(|n| TaskId::new(n.to_string()).unwrap())
        .collect();
    let many_refreshed = tracker.by_ids(&many_ids).await.expect("chunked bulkfetch");
    assert_eq!(many_refreshed.len(), 105);
    assert_eq!(bulk_server.recorded().len(), 3); // 1 + 2 chunked calls

    // 2. HTTP 500 on bulkfetch must fail with Unavailable (never turn failed fetch into missing).
    let server_500 = MockJiraServer::start(Arc::new(|_| {
        FixtureAction::text(500, vec![], "internal failure")
    }))
    .await;
    let (sleeper2, _) = recording_sleeper();
    let mut cfg2 = jira_config(&server_500.base_url);
    cfg2.max_retries = 1;
    let tracker2 = JiraTracker::with_credentials_and_sleeper(
        cfg2,
        "fake-user@example.invalid",
        "fake-token",
        sleeper2,
    )
    .unwrap();
    let err = tracker2
        .by_ids(&[TaskId::new("60001").unwrap()])
        .await
        .expect_err("500 must be Unavailable");
    assert!(matches!(err, TrackerError::Unavailable { .. }), "{err:?}");

    // 3. Abrupt connection drop (transport error) must return Unavailable (never omit).
    let drop_server = MockJiraServer::start(Arc::new(|_| FixtureAction::DropConnection)).await;
    let (sleeper3, _) = recording_sleeper();
    let mut cfg3 = jira_config(&drop_server.base_url);
    cfg3.max_retries = 1;
    let tracker3 = JiraTracker::with_credentials_and_sleeper(
        cfg3,
        "fake-user@example.invalid",
        "fake-token",
        sleeper3,
    )
    .unwrap();
    let err = tracker3
        .by_ids(&[TaskId::new("60001").unwrap()])
        .await
        .expect_err("transport error must be Unavailable");
    assert!(matches!(err, TrackerError::Unavailable { .. }), "{err:?}");
}

#[tokio::test]
async fn g_credentials_never_appear_in_debug_or_error_strings() {
    let fake_email = "secret-bot@example.invalid";
    let fake_token = "ATATT3x_FAKE_SUPER_SECRET_TOKEN_987654321";

    // Server echoes back the Authorization header and raw token in a 401 body.
    let echo_server = MockJiraServer::start(Arc::new(move |req| {
        let auth = req
            .headers
            .get("authorization")
            .cloned()
            .unwrap_or_default();
        FixtureAction::text(
            401,
            vec![],
            format!(
                "unauthorized for {fake_email} api_token={fake_token} Authorization: {auth} Bearer sk-secret-1234567890"
            ),
        )
    }))
    .await;

    let (sleeper, _) = recording_sleeper();
    let tracker = JiraTracker::with_credentials_and_sleeper(
        jira_config(&echo_server.base_url),
        fake_email,
        fake_token,
        sleeper,
    )
    .unwrap();

    // Debug output must never reveal email or token.
    let debug_str = format!("{tracker:?}");
    assert!(!debug_str.contains(fake_email), "{debug_str}");
    assert!(!debug_str.contains(fake_token), "{debug_str}");
    assert!(debug_str.contains("[REDACTED]"), "{debug_str}");

    // 401 does not retry and redacts every credential form from the returned error.
    let err = tracker
        .by_states(&[TrackerState::Open])
        .await
        .expect_err("401 must fail");
    assert_eq!(echo_server.recorded().len(), 1, "401 must not retry");
    let err_display = err.to_string();
    let err_debug = format!("{err:?}");
    for rendered in [&err_display, &err_debug] {
        assert!(!rendered.contains(fake_email), "leaked email: {rendered}");
        assert!(!rendered.contains(fake_token), "leaked token: {rendered}");
        assert!(
            !rendered.contains("sk-secret-1234567890"),
            "leaked bearer token: {rendered}"
        );
        assert!(
            rendered.contains("[REDACTED]"),
            "missing marker: {rendered}"
        );
    }

    // Missing env var error names ONLY the missing variable.
    let mut missing_cfg = jira_config(&echo_server.base_url);
    missing_cfg.email_env = "SYMPHONY_DEFINITELY_UNSET_JIRA_EMAIL_TEST_VAR".to_owned();
    let missing_err =
        JiraTracker::from_config(missing_cfg).expect_err("unset env var must fail at startup");
    let msg = missing_err.to_string();
    assert!(
        msg.contains("SYMPHONY_DEFINITELY_UNSET_JIRA_EMAIL_TEST_VAR"),
        "{msg}"
    );
}

#[test]
fn h_invalid_config_errors_rejected_at_load_and_validation() {
    let base_workflow = |tracker_block: &str| {
        format!(
            r#"---
tracker:
{tracker_block}
workspace:
  root: /tmp/symphony-worktrees
  base_ref: refs/heads/main
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - [cargo, check]
---
{{{{ issue.title }}}}
"#
        )
    };

    // Valid Jira workflow parses and validates cleanly.
    let valid_wf = Workflow::parse_str(&base_workflow(
        r#"  kind: jira
  required_labels: [symphony]
  base_url: https://example.atlassian.net
  project: ENG
  email_env: SYMPHONY_JIRA_EMAIL
  api_token_env: SYMPHONY_JIRA_API_TOKEN
  canceled_statuses: [Canceled, "Won't Do"]"#,
    ))
    .expect("valid jira workflow parses");
    validate_tracker_config(&valid_wf.config.tracker).expect("valid jira config validates");

    // Scoped-token Atlassian Gateway base_url with path prefix is accepted.
    let gateway_wf = Workflow::parse_str(&base_workflow(
        r#"  kind: jira
  base_url: https://api.atlassian.com/ex/jira/cloud-id-12345/
  project: ENG
  email_env: SYMPHONY_JIRA_EMAIL
  api_token_env: SYMPHONY_JIRA_API_TOKEN"#,
    ))
    .expect("gateway jira workflow parses");
    let gateway_cfg = JiraTrackerConfig::from_tracker_config(&gateway_wf.config.tracker)
        .expect("gateway validates");
    assert_eq!(
        gateway_cfg.base_url,
        "https://api.atlassian.com/ex/jira/cloud-id-12345"
    );

    // Loopback http is permitted for fixtures.
    let loopback_wf = Workflow::parse_str(&base_workflow(
        r#"  kind: jira
  base_url: http://127.0.0.1:18080
  jql: "project = ENG ORDER BY created ASC"
  email_env: SYMPHONY_JIRA_EMAIL
  api_token_env: SYMPHONY_JIRA_API_TOKEN"#,
    ))
    .expect("loopback jira workflow parses");
    validate_tracker_config(&loopback_wf.config.tracker).expect("loopback http validates");

    let invalid_cases: &[(&str, &str, &str)] = &[
        (
            "non-loopback http",
            r#"  kind: jira
  base_url: http://example.atlassian.net
  project: ENG
  email_env: SYMPHONY_JIRA_EMAIL
  api_token_env: SYMPHONY_JIRA_API_TOKEN"#,
            "loopback",
        ),
        (
            "embedded credentials in base_url",
            r#"  kind: jira
  base_url: https://user:pass@example.atlassian.net
  project: ENG
  email_env: SYMPHONY_JIRA_EMAIL
  api_token_env: SYMPHONY_JIRA_API_TOKEN"#,
            "credentials",
        ),
        (
            "missing project and jql",
            r#"  kind: jira
  base_url: https://example.atlassian.net
  email_env: SYMPHONY_JIRA_EMAIL
  api_token_env: SYMPHONY_JIRA_API_TOKEN"#,
            "project",
        ),
        (
            "literal email instead of env var name",
            r#"  kind: jira
  base_url: https://example.atlassian.net
  project: ENG
  email_env: alice@example.com
  api_token_env: SYMPHONY_JIRA_API_TOKEN"#,
            "environment variable name",
        ),
        (
            "unknown jira tracker field",
            r#"  kind: jira
  base_url: https://example.atlassian.net
  project: ENG
  email_env: SYMPHONY_JIRA_EMAIL
  api_token_env: SYMPHONY_JIRA_API_TOKEN
  bogus_option: true"#,
            "unknown field",
        ),
        (
            "invalid priority rank",
            r#"  kind: jira
  base_url: https://example.atlassian.net
  project: ENG
  email_env: SYMPHONY_JIRA_EMAIL
  api_token_env: SYMPHONY_JIRA_API_TOKEN
  priority_map:
    Blocker: 9"#,
            "priority",
        ),
    ];

    for (name, block, expected_substr) in invalid_cases {
        let wf = Workflow::parse_str(&base_workflow(block))
            .unwrap_or_else(|e| panic!("case `{name}` should parse core envelope: {e}"));
        let err = validate_tracker_config(&wf.config.tracker)
            .expect_err(&format!("case `{name}` must fail validation"));
        let msg = err.to_string().to_lowercase();
        assert!(
            msg.contains(&expected_substr.to_lowercase()),
            "case `{name}` error `{msg}` did not contain `{expected_substr}`"
        );
    }

    // Local tracker must still reject extra adapter keys at Workflow::parse_str.
    let err = Workflow::parse_str(&base_workflow(
        r#"  kind: local
  base_url: https://example.atlassian.net"#,
    ))
    .expect_err("local tracker must reject unknown fields");
    assert!(err.to_string().contains("tracker.base_url"), "{err}");
}

#[tokio::test]
async fn i_base_url_preserves_gateway_path_prefix() {
    let server = MockJiraServer::start(Arc::new(|req| {
        if req.path == "/ex/jira/cloud-42/rest/api/3/search/jql" {
            FixtureAction::json(
                200,
                json!({
                    "issues": [sample_issue("80001", "ENG-80", "Gateway issue", ("To Do", "new"), Some("Medium"), &[], "2026-12-01T00:00:00Z")],
                    "isLast": true
                }),
            )
        } else if req.path == "/ex/jira/cloud-42/rest/api/3/issue/bulkfetch" {
            FixtureAction::json(
                200,
                json!({
                    "issues": [sample_issue("80001", "ENG-80", "Gateway issue", ("Done", "done"), Some("Medium"), &[], "2026-12-02T00:00:00Z")]
                }),
            )
        } else {
            FixtureAction::text(404, vec![], format!("unexpected path {}", req.path))
        }
    }))
    .await;

    let prefixed_url = format!("{}/ex/jira/cloud-42/", server.base_url);
    let (sleeper, _) = recording_sleeper();
    let tracker = JiraTracker::with_credentials_and_sleeper(
        jira_config(&prefixed_url),
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    let discovered = tracker.by_states(&[TrackerState::Open]).await.unwrap();
    assert_eq!(discovered.len(), 1);
    let refreshed = tracker
        .by_ids(&[TaskId::new("80001").unwrap()])
        .await
        .unwrap();
    assert_eq!(refreshed.len(), 1);
    assert_eq!(refreshed[0].state, TrackerState::Done);
}

#[tokio::test]
async fn j_missing_issues_field_on_200_returns_unavailable() {
    let server = MockJiraServer::start_sequence(vec![
        FixtureAction::json(
            200,
            json!({
                "issues": [sample_issue("90001", "ENG-90", "Cached issue", ("To Do", "new"), Some("High"), &[], "2026-12-01T00:00:00Z")],
                "isLast": true
            }),
        ),
        FixtureAction::json(200, json!({})),
        FixtureAction::json(200, json!({})),
    ])
    .await;

    let (sleeper, _) = recording_sleeper();
    let tracker = JiraTracker::with_credentials_and_sleeper(
        jira_config(&server.base_url),
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    // Seed cache first.
    let seeded = tracker.by_states(&[TrackerState::Open]).await.unwrap();
    assert_eq!(seeded.len(), 1);

    // Bulkfetch `200 {}` must be a decode error (`Unavailable`), never `Ok([])`, and keep cache intact.
    let bulk_err = tracker
        .by_ids(&[TaskId::new("90001").unwrap()])
        .await
        .expect_err("bulkfetch 200 {} must return Unavailable");
    assert!(
        matches!(bulk_err, TrackerError::Unavailable { .. }),
        "{bulk_err:?}"
    );
    assert!(
        tracker.cached_task("90001").is_some(),
        "failed bulkfetch must not evict cached tasks"
    );

    // Search `200 {}` must also return `Unavailable`.
    let search_err = tracker
        .by_states(&[TrackerState::Open])
        .await
        .expect_err("search 200 {} must return Unavailable");
    assert!(
        matches!(search_err, TrackerError::Unavailable { .. }),
        "{search_err:?}"
    );
    assert!(
        tracker.cached_task("90001").is_some(),
        "failed search must not evict cached tasks"
    );
}

#[tokio::test]
async fn k_bulkfetch_chunk_2_failure_returns_error_nothing_missing() {
    let server = MockJiraServer::start_sequence(vec![
        // Seed issue 91105 (in chunk 2) into cache via search.
        FixtureAction::json(
            200,
            json!({
                "issues": [sample_issue("91105", "ENG-105", "Chunk 2 issue", ("To Do", "new"), Some("High"), &[], "2026-12-01T00:00:00Z")],
                "isLast": true
            }),
        ),
        // Chunk 1 (100 IDs) succeeds with empty issues list.
        FixtureAction::json(200, json!({ "issues": [] })),
        // Chunk 2 (5 IDs) fails with HTTP 500.
        FixtureAction::text(500, vec![], "chunk 2 failed"),
    ])
    .await;

    let (sleeper, _) = recording_sleeper();
    let mut cfg = jira_config(&server.base_url);
    cfg.max_retries = 0;
    let tracker = JiraTracker::with_credentials_and_sleeper(
        cfg,
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    tracker.by_states(&[TrackerState::Open]).await.unwrap();
    assert!(tracker.cached_task("91105").is_some());

    let ids: Vec<TaskId> = (91001..=91105)
        .map(|n| TaskId::new(n.to_string()).unwrap())
        .collect();
    let err = tracker
        .by_ids(&ids)
        .await
        .expect_err("chunk 2 failure must fail the entire by_ids call");
    assert!(matches!(err, TrackerError::Unavailable { .. }), "{err:?}");
    assert_eq!(server.recorded().len(), 3);
    assert!(
        tracker.cached_task("91105").is_some(),
        "failed multi-chunk bulkfetch must not mark any ID missing"
    );
}

#[tokio::test]
async fn l_oversized_2xx_body_returns_unavailable() {
    let oversized_padding = "x".repeat(2048);
    let body = json!({
        "issues": [sample_issue("92001", "ENG-92", &oversized_padding, ("To Do", "new"), None, &[], "2026-12-01T00:00:00Z")],
        "isLast": true
    });
    let server = MockJiraServer::start_sequence(vec![FixtureAction::json(200, body)]).await;

    let (sleeper, _) = recording_sleeper();
    let mut cfg = jira_config(&server.base_url);
    cfg.max_response_bytes = 1024;
    let tracker = JiraTracker::with_credentials_and_sleeper(
        cfg,
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    let err = tracker
        .by_states(&[TrackerState::Open])
        .await
        .expect_err("oversized 2xx body must return Unavailable");
    assert!(matches!(err, TrackerError::Unavailable { .. }), "{err:?}");
    assert!(
        err.to_string().contains("exceeded maximum size"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn m_non_json_2xx_body_returns_unavailable() {
    let server = MockJiraServer::start_sequence(vec![
        FixtureAction::text(
            200,
            vec![("Content-Type", "text/html")],
            "<html>login</html>",
        ),
        FixtureAction::text(200, vec![("Content-Type", "text/plain")], "not json"),
    ])
    .await;

    let (sleeper, _) = recording_sleeper();
    let tracker = JiraTracker::with_credentials_and_sleeper(
        jira_config(&server.base_url),
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    let search_err = tracker
        .by_states(&[TrackerState::Open])
        .await
        .expect_err("non-JSON 2xx search body must return Unavailable");
    assert!(
        matches!(search_err, TrackerError::Unavailable { .. }),
        "{search_err:?}"
    );

    let bulk_err = tracker
        .by_ids(&[TaskId::new("93001").unwrap()])
        .await
        .expect_err("non-JSON 2xx bulkfetch body must return Unavailable");
    assert!(
        matches!(bulk_err, TrackerError::Unavailable { .. }),
        "{bulk_err:?}"
    );
}

#[tokio::test]
async fn n_3xx_redirect_is_not_followed_and_returns_unavailable() {
    let server = MockJiraServer::start(Arc::new(|_| {
        FixtureAction::text(
            302,
            vec![("Location", "http://127.0.0.1:9/elsewhere")],
            "redirect",
        )
    }))
    .await;

    let (sleeper, sleeps) = recording_sleeper();
    let tracker = JiraTracker::with_credentials_and_sleeper(
        jira_config(&server.base_url),
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    let err = tracker
        .by_states(&[TrackerState::Open])
        .await
        .expect_err("3xx redirect must return Unavailable");
    assert!(matches!(err, TrackerError::Unavailable { .. }), "{err:?}");
    assert!(err.to_string().contains("302"), "unexpected error: {err}");
    assert_eq!(
        server.recorded().len(),
        1,
        "3xx redirect must not be followed or retried"
    );
    assert!(sleeps.lock().unwrap().is_empty());
}

#[tokio::test]
async fn o_search_is_last_false_without_next_page_token_returns_unavailable() {
    let server = MockJiraServer::start_sequence(vec![
        FixtureAction::json(
            200,
            json!({
                "issues": [sample_issue("94001", "ENG-94", "Partial", ("To Do", "new"), None, &[], "2026-12-01T00:00:00Z")],
                "isLast": false
            }),
        ),
        FixtureAction::json(
            200,
            json!({
                "issues": [sample_issue("94002", "ENG-95", "Partial empty token", ("To Do", "new"), None, &[], "2026-12-01T00:00:00Z")],
                "nextPageToken": "",
                "isLast": false
            }),
        ),
    ])
    .await;

    let (sleeper, _) = recording_sleeper();
    let tracker = JiraTracker::with_credentials_and_sleeper(
        jira_config(&server.base_url),
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    for label in ["missing nextPageToken", "empty nextPageToken"] {
        let err = tracker
            .by_states(&[TrackerState::Open])
            .await
            .expect_err(&format!(
                "isLast=false with {label} must return Unavailable"
            ));
        assert!(matches!(err, TrackerError::Unavailable { .. }), "{err:?}");
        assert!(
            err.to_string().contains("nextPageToken"),
            "unexpected error for {label}: {err}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn p_per_call_deadline_expires_with_paused_time() {
    let server = MockJiraServer::start(Arc::new(|_| {
        FixtureAction::text(503, vec![("Retry-After", "30")], "overloaded")
    }))
    .await;

    let tokio_sleeper: SleepFn = Arc::new(|delay| {
        Box::pin(async move {
            tokio::time::sleep(delay).await;
        })
    });
    let mut cfg = jira_config(&server.base_url);
    cfg.call_timeout_ms = 5_000;
    cfg.retry_max_backoff_ms = 30_000;
    cfg.max_retries = 5;

    let tracker = JiraTracker::with_credentials_and_sleeper(
        cfg,
        "fake-user@example.invalid",
        "fake-token",
        tokio_sleeper,
    )
    .unwrap();

    let err_states = tracker
        .by_states(&[TrackerState::Open])
        .await
        .expect_err("by_states must fail when per-call deadline expires");
    assert!(
        matches!(err_states, TrackerError::Unavailable { .. }),
        "{err_states:?}"
    );
    assert!(
        err_states
            .to_string()
            .to_lowercase()
            .contains("deadline exceeded"),
        "unexpected error: {err_states}"
    );

    let err_ids = tracker
        .by_ids(&[TaskId::new("95001").unwrap()])
        .await
        .expect_err("by_ids must fail when per-call deadline expires");
    assert!(
        matches!(err_ids, TrackerError::Unavailable { .. }),
        "{err_ids:?}"
    );
    assert!(
        err_ids
            .to_string()
            .to_lowercase()
            .contains("deadline exceeded"),
        "unexpected error: {err_ids}"
    );
}

#[tokio::test]
async fn q_snapshot_drops_open_issue_leaving_jql_scope_and_preserves_on_error() {
    let server = MockJiraServer::start_sequence(vec![
        // 1. Initial Open poll sees ENG-96 and ENG-97.
        FixtureAction::json(
            200,
            json!({
                "issues": [
                    sample_issue("96001", "ENG-96", "Stays in scope", ("To Do", "new"), Some("High"), &[], "2026-12-01T00:00:00Z"),
                    sample_issue("96002", "ENG-97", "Leaves scope later", ("To Do", "new"), Some("Medium"), &[], "2026-12-01T00:00:00Z")
                ],
                "isLast": true
            }),
        ),
        // 2. Refresh a terminal Done issue ENG-98 via by_ids.
        FixtureAction::json(
            200,
            json!({
                "issues": [
                    sample_issue("96003", "ENG-98", "Already done", ("Done", "done"), Some("Low"), &[], "2026-12-01T00:00:00Z")
                ]
            }),
        ),
        // 3. Failing Open poll must leave snapshot untouched.
        FixtureAction::text(500, vec![], "transient failure"),
        // 4. Subsequent complete Open poll only returns ENG-96 (ENG-97 left JQL scope).
        FixtureAction::json(
            200,
            json!({
                "issues": [
                    sample_issue("96001", "ENG-96", "Stays in scope", ("To Do", "new"), Some("High"), &[], "2026-12-02T00:00:00Z")
                ],
                "isLast": true
            }),
        ),
    ])
    .await;

    let (sleeper, _) = recording_sleeper();
    let mut cfg = jira_config(&server.base_url);
    cfg.max_retries = 0;
    let tracker = JiraTracker::with_credentials_and_sleeper(
        cfg,
        "fake-user@example.invalid",
        "fake-token",
        sleeper,
    )
    .unwrap();

    tracker.by_states(&[TrackerState::Open]).await.unwrap();
    tracker
        .by_ids(&[TaskId::new("96003").unwrap()])
        .await
        .unwrap();
    assert_eq!(tracker.cached_tasks().len(), 3);

    // Failed by_states leaves snapshot untouched.
    tracker
        .by_states(&[TrackerState::Open])
        .await
        .expect_err("500 must fail");
    assert_eq!(tracker.cached_tasks().len(), 3);
    assert!(tracker.cached_task("96002").is_some());

    // Complete Open by_states drops ENG-97 while keeping ENG-96 (Open) and ENG-98 (Done).
    tracker.by_states(&[TrackerState::Open]).await.unwrap();
    assert!(tracker.cached_task("96001").is_some());
    assert!(
        tracker.cached_task("96002").is_none(),
        "Open issue that left JQL scope must be dropped from snapshot"
    );
    assert_eq!(
        tracker.cached_task("96003").map(|t| t.state),
        Some(TrackerState::Done),
        "non-Open cached tasks must be preserved"
    );
}
