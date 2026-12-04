#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet};

use serde_json::json;
use symphony_core::{
    Task, TaskId, Tracker, TrackerConfig, TrackerKind, TrackerState, redact_and_bound,
};
use symphony_trackers::{JiraTracker, validate_tracker_config};

const ENV_BASE_URL: &str = "SYMPHONY_JIRA_PROBE_BASE_URL";
const ENV_JQL: &str = "SYMPHONY_JIRA_PROBE_JQL";
const ENV_EMAIL: &str = "SYMPHONY_JIRA_EMAIL";
const ENV_API_TOKEN: &str = "SYMPHONY_JIRA_API_TOKEN";
const FABRICATED_MISSING_ID: &str = "999999999";

fn env_is_present(name: &str) -> bool {
    std::env::var_os(name)
        .is_some_and(|val| !val.as_encoded_bytes().iter().all(u8::is_ascii_whitespace))
}

fn read_non_secret_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|val| val.trim().to_owned())
        .filter(|val| !val.is_empty())
}

fn assert_unique_task_ids(label: &str, tasks: &[Task]) {
    let mut seen = HashSet::with_capacity(tasks.len());
    for task in tasks {
        assert!(
            seen.insert(task.id.clone()),
            "{label}: duplicate TaskId `{}`",
            task.id
        );
    }
}

// Print only structural metadata so customer ticket content and credentials never leak into test logs.
fn print_task_summary(task: &Task) {
    let dispatchability = if task.dispatchability.is_eligible() {
        "eligible"
    } else {
        "ineligible"
    };
    match task.priority {
        Some(priority) => println!(
            "  id={} key={} state={} priority={} deps={} dispatchability={}",
            task.id,
            task.identifier,
            task.state,
            priority,
            task.dependencies.len(),
            dispatchability,
        ),
        None => println!(
            "  id={} key={} state={} priority=none deps={} dispatchability={}",
            task.id,
            task.identifier,
            task.state,
            task.dependencies.len(),
            dispatchability,
        ),
    }
}

#[tokio::test]
#[ignore = "opt-in read-only live Jira Cloud probe; requires SYMPHONY_JIRA_PROBE_* and SYMPHONY_JIRA_* env vars"]
async fn live_jira_read_only_probe() {
    let Some(base_url) = read_non_secret_env(ENV_BASE_URL) else {
        println!("SKIP: {ENV_BASE_URL}");
        return;
    };
    let Some(jql) = read_non_secret_env(ENV_JQL) else {
        println!("SKIP: {ENV_JQL}");
        return;
    };
    if !env_is_present(ENV_EMAIL) {
        println!("SKIP: {ENV_EMAIL}");
        return;
    }
    if !env_is_present(ENV_API_TOKEN) {
        println!("SKIP: {ENV_API_TOKEN}");
        return;
    }

    let mut settings = BTreeMap::new();
    settings.insert("base_url".to_owned(), json!(base_url));
    settings.insert("jql".to_owned(), json!(jql));
    settings.insert("email_env".to_owned(), json!(ENV_EMAIL));
    settings.insert("api_token_env".to_owned(), json!(ENV_API_TOKEN));

    let tracker_config = TrackerConfig {
        kind: TrackerKind::Jira,
        required_labels: Vec::new(),
        settings,
    };

    if let Err(err) = validate_tracker_config(&tracker_config) {
        panic!(
            "validate_tracker_config failed: {}",
            redact_and_bound(&err.to_string(), 512)
        );
    }

    let tracker = match JiraTracker::from_tracker_config(&tracker_config) {
        Ok(tracker) => tracker,
        Err(err) => panic!(
            "JiraTracker::from_tracker_config failed: {}",
            redact_and_bound(&err.to_string(), 512)
        ),
    };

    let open_tasks = tracker
        .by_states(&[TrackerState::Open])
        .await
        .unwrap_or_else(|err| panic!("by_states([Open]) failed: {err}"));
    assert_unique_task_ids("by_states([Open])", &open_tasks);
    println!("by_states([Open]): count={}", open_tasks.len());
    for task in &open_tasks {
        print_task_summary(task);
    }

    let terminal_tasks = tracker
        .by_states(&[TrackerState::Done, TrackerState::Canceled])
        .await
        .unwrap_or_else(|err| panic!("by_states([Done, Canceled]) failed: {err}"));
    assert_unique_task_ids("by_states([Done, Canceled])", &terminal_tasks);
    println!(
        "by_states([Done, Canceled]): count={}",
        terminal_tasks.len()
    );
    for task in &terminal_tasks {
        print_task_summary(task);
    }

    let mut expected_ids = HashSet::new();
    let mut lookup_ids = Vec::new();
    for task in open_tasks.iter().chain(terminal_tasks.iter()) {
        if expected_ids.insert(task.id.clone()) {
            lookup_ids.push(task.id.clone());
        }
    }

    let fabricated_id =
        TaskId::new(FABRICATED_MISSING_ID).expect("fabricated missing task id is non-empty");
    assert!(
        !expected_ids.contains(&fabricated_id),
        "fabricated id `{fabricated_id}` unexpectedly appeared in discovery results"
    );
    lookup_ids.push(fabricated_id.clone());

    let fetched_tasks = tracker
        .by_ids(&lookup_ids)
        .await
        .unwrap_or_else(|err| panic!("by_ids failed: {err}"));
    assert_unique_task_ids("by_ids", &fetched_tasks);
    println!(
        "by_ids(requested={}): count={}",
        lookup_ids.len(),
        fetched_tasks.len()
    );
    for task in &fetched_tasks {
        print_task_summary(task);
    }

    let fetched_ids: HashSet<TaskId> = fetched_tasks.iter().map(|task| task.id.clone()).collect();
    for expected_id in &expected_ids {
        assert!(
            fetched_ids.contains(expected_id),
            "by_ids omitted discovered TaskId `{expected_id}`"
        );
    }
    assert!(
        !fetched_ids.contains(&fabricated_id),
        "by_ids unexpectedly returned fabricated missing TaskId `{fabricated_id}`"
    );
}
