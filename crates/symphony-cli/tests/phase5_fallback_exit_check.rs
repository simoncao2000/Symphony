#![forbid(unsafe_code)]

// Reuse the CLI composition with an in-process scripted adapter registry so the
// real `symphony` service, scheduler, worker, SQLite journal, Unix socket IPC,
// and compiled CLI binary execute end-to-end without any live provider.
#[path = "../src/adapters.rs"]
mod adapters;
#[path = "../src/evidence.rs"]
mod evidence;
#[allow(dead_code)]
#[path = "../src/ipc.rs"]
mod ipc;
#[path = "../src/logging.rs"]
mod logging;
#[allow(dead_code)]
#[path = "../src/project.rs"]
mod project;
#[allow(dead_code)]
#[path = "../src/service.rs"]
mod service;
#[allow(dead_code)]
#[path = "../src/views.rs"]
mod views;
#[allow(dead_code)]
#[path = "../src/worker.rs"]
mod worker;

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use project::ProjectPaths;
use serde_json::Value;
use symphony_core::{
    AccountObservation, AdapterBuildContext, AdapterRegistry, Agent, AgentError, AgentFactory,
    Availability, BoxFuture, CapabilityStatus, Journal, ModelCapability, ProjectDb,
    ProviderCapabilities, ProviderConfig, ProviderId, ProviderLimitSnapshot, ProviderLimitWindow,
    QuotaGroupId, RunContext, Session, SessionEvent, TaskId, TeardownReceiptDocument, TrackerId,
    TurnInput, TurnOutcome, UsageSnapshot, receipt_path_for_generation,
};
use tempfile::{Builder, TempDir};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

#[derive(Debug, Clone)]
enum DiscoverScript {
    Ok,
    AuthFailed(&'static str),
    Unsupported(&'static str),
    MissingCapability,
    Hang,
}

#[derive(Debug, Clone)]
struct SessionScript {
    session_id: String,
    usage_events: Vec<(String, UsageSnapshot)>,
    rate_limit_event: Option<(
        Option<chrono::DateTime<Utc>>,
        String,
        Option<ProviderLimitSnapshot>,
    )>,
    outcome: SessionOutcomeScript,
}

#[derive(Debug, Clone)]
enum SessionOutcomeScript {
    Hold,
    Fail(AgentError),
}

#[derive(Debug, Clone)]
struct OpenedRecord {
    provider: ProviderId,
}

#[derive(Debug, Clone)]
struct TurnRecord {
    provider: ProviderId,
    prompt: String,
    controller_feedback: Option<String>,
}

#[derive(Default)]
struct HarnessState {
    discover_scripts: Mutex<HashMap<String, DiscoverScript>>,
    session_scripts: Mutex<HashMap<String, VecDeque<SessionScript>>>,
    discover_calls: Mutex<Vec<String>>,
    opened: Mutex<Vec<OpenedRecord>>,
    closed: Mutex<Vec<(String, ProviderId, u64)>>,
    turns: Mutex<Vec<TurnRecord>>,
    event_order: Mutex<Vec<String>>,
    hang_entered: Notify,
}

impl HarnessState {
    fn set_discover(&self, provider: &str, script: DiscoverScript) {
        self.discover_scripts
            .lock()
            .unwrap()
            .insert(provider.to_owned(), script);
    }

    fn push_session(&self, provider: &str, script: SessionScript) {
        self.session_scripts
            .lock()
            .unwrap()
            .entry(provider.to_owned())
            .or_default()
            .push_back(script);
    }

    fn discover_calls(&self) -> Vec<String> {
        self.discover_calls.lock().unwrap().clone()
    }

    fn discover_count(&self, provider: &str) -> usize {
        self.discover_calls
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.as_str() == provider)
            .count()
    }

    fn opened_count(&self, provider: &str) -> usize {
        self.opened
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.provider.as_str() == provider)
            .count()
    }

    fn turns(&self) -> Vec<TurnRecord> {
        self.turns.lock().unwrap().clone()
    }

    fn event_order(&self) -> Vec<String> {
        self.event_order.lock().unwrap().clone()
    }

    fn closed_count(&self, provider: &str) -> usize {
        self.closed
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, p, _)| p.as_str() == provider)
            .count()
    }
}

struct ScriptedAdapter {
    id: ProviderId,
    config: Option<ProviderConfig>,
    state: Arc<HarnessState>,
}

impl AgentFactory for ScriptedAdapter {
    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn validate_static_policy(&self, _: &ProviderConfig) -> Result<(), AgentError> {
        Ok(())
    }

    fn validate_runtime(&self, _: &ProviderConfig) -> Result<(), AgentError> {
        Ok(())
    }

    fn build(&self, context: AdapterBuildContext) -> Result<Box<dyn Agent>, AgentError> {
        Ok(Box::new(Self {
            id: self.id.clone(),
            config: Some(context.provider_config),
            state: self.state.clone(),
        }))
    }
}

impl Agent for ScriptedAdapter {
    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn discover(&self) -> BoxFuture<'_, Result<Availability, AgentError>> {
        Box::pin(async {
            let config = self.config.as_ref().unwrap();
            let provider = self.id.as_str().to_owned();
            self.state
                .discover_calls
                .lock()
                .unwrap()
                .push(provider.clone());
            let script = self
                .state
                .discover_scripts
                .lock()
                .unwrap()
                .get(&provider)
                .cloned()
                .unwrap_or(DiscoverScript::Ok);
            match script {
                DiscoverScript::Hang => {
                    self.state.hang_entered.notify_waiters();
                    std::future::pending::<Result<Availability, AgentError>>().await
                }
                DiscoverScript::AuthFailed(msg) => Err(AgentError::Authentication {
                    message: msg.to_owned(),
                }),
                DiscoverScript::Unsupported(msg) => Err(AgentError::Unsupported {
                    message: msg.to_owned(),
                }),
                DiscoverScript::MissingCapability => Ok(Availability {
                    provider: self.id.clone(),
                    account: AccountObservation::Observed(config.account_class.clone()),
                    // Omit configured model so authorization rejects with MissingCapability.
                    models: Some(vec![ModelCapability {
                        id: symphony_core::ModelId::new("unrelated-other-model").unwrap(),
                        supported_efforts: vec![],
                    }]),
                    app_server_capability: CapabilityStatus::Supported,
                    capabilities: ProviderCapabilities::codex_observed(),
                    rate_limit_reset_at: None,
                    limits: None,
                }),
                DiscoverScript::Ok => Ok(Availability {
                    provider: self.id.clone(),
                    account: AccountObservation::Observed(config.account_class.clone()),
                    models: Some(vec![ModelCapability {
                        id: config.model.clone(),
                        supported_efforts: config.effort.into_iter().collect(),
                    }]),
                    app_server_capability: CapabilityStatus::Supported,
                    capabilities: ProviderCapabilities::codex_observed(),
                    rate_limit_reset_at: None,
                    limits: None,
                }),
            }
        })
    }

    fn open(&self, context: RunContext) -> BoxFuture<'_, Result<Box<dyn Session>, AgentError>> {
        Box::pin(async move {
            let provider = self.id.as_str().to_owned();
            let script = self
                .state
                .session_scripts
                .lock()
                .unwrap()
                .get_mut(&provider)
                .and_then(VecDeque::pop_front)
                .unwrap_or_else(|| SessionScript {
                    session_id: format!("{provider}-g{}", context.generation),
                    usage_events: vec![],
                    rate_limit_event: None,
                    outcome: SessionOutcomeScript::Hold,
                });
            let session_id = script.session_id.clone();
            self.state.opened.lock().unwrap().push(OpenedRecord {
                provider: self.id.clone(),
            });
            self.state
                .event_order
                .lock()
                .unwrap()
                .push(format!("open:{provider}:g{}", context.generation));
            let events = VecDeque::from([SessionEvent::ThreadStarted {
                thread_id: session_id.clone(),
            }]);
            Ok(Box::new(ScriptedSession {
                provider: self.id.clone(),
                context,
                session_id,
                script,
                events,
                state: self.state.clone(),
            }) as Box<dyn Session>)
        })
    }
}

struct ScriptedSession {
    provider: ProviderId,
    context: RunContext,
    session_id: String,
    script: SessionScript,
    events: VecDeque<SessionEvent>,
    state: Arc<HarnessState>,
}

impl Session for ScriptedSession {
    fn session_id(&self) -> &str {
        &self.session_id
    }

    fn generation(&self) -> u64 {
        self.context.generation
    }

    fn start_turn(&mut self, input: TurnInput) -> BoxFuture<'_, Result<String, AgentError>> {
        Box::pin(async move {
            let turn_id = format!("{}-turn-g{}", self.provider, self.context.generation);
            if let TurnInput::Initial {
                prompt,
                controller_feedback,
            } = input
            {
                self.state.turns.lock().unwrap().push(TurnRecord {
                    provider: self.provider.clone(),
                    prompt,
                    controller_feedback,
                });
            }
            self.events.push_back(SessionEvent::TurnStarted {
                thread_id: self.session_id.clone(),
                turn_id: turn_id.clone(),
            });
            for (thread_id, snapshot) in self.script.usage_events.drain(..) {
                self.events.push_back(SessionEvent::UsageUpdated {
                    thread_id,
                    snapshot,
                });
            }
            if let Some((reset_at, detail, limits)) = self.script.rate_limit_event.take() {
                self.events.push_back(SessionEvent::RateLimitUpdated {
                    reset_at,
                    detail,
                    active: true,
                    limits,
                });
            }
            match &self.script.outcome {
                SessionOutcomeScript::Hold => {}
                SessionOutcomeScript::Fail(error) => {
                    self.events.push_back(SessionEvent::TransportFailed {
                        error: error.clone(),
                    });
                }
            }
            Ok(turn_id)
        })
    }

    fn next_event(&mut self) -> BoxFuture<'_, Option<SessionEvent>> {
        Box::pin(async {
            match self.events.pop_front() {
                Some(event) => Some(event),
                None => std::future::pending().await,
            }
        })
    }

    fn interrupt(&mut self) -> BoxFuture<'_, Result<(), AgentError>> {
        Box::pin(async {
            self.events.push_back(SessionEvent::TurnCompleted {
                thread_id: self.session_id.clone(),
                turn_id: format!("{}-turn-g{}", self.provider, self.context.generation),
                outcome: TurnOutcome::Interrupted {
                    reason: "fixture stopped".into(),
                },
            });
            Ok(())
        })
    }

    fn close<'a>(self: Box<Self>) -> BoxFuture<'a, Result<(), AgentError>> {
        let provider = self.provider;
        let task_id = self.context.task_id.as_str().to_owned();
        let generation = self.context.generation;
        let state = self.state;
        Box::pin(async move {
            state
                .closed
                .lock()
                .unwrap()
                .push((task_id, provider.clone(), generation));
            state
                .event_order
                .lock()
                .unwrap()
                .push(format!("close:{provider}:g{generation}"));
            Ok(())
        })
    }
}

struct Project {
    _root: TempDir,
    repo: PathBuf,
    workflow: PathBuf,
    paths: ProjectPaths,
    state: Arc<HarnessState>,
}

impl Project {
    fn new(config: &str) -> Self {
        // Keep root under /tmp with a short prefix so Unix socket paths stay well below macOS's
        // 104-byte SUN_LEN limit.
        let root = Builder::new().prefix("s5").tempdir_in("/tmp").unwrap();
        let repo = root.path().join("r");
        fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        let tree = git(&repo, &["write-tree"]);
        let head = git(&repo, &["commit-tree", &tree, "-m", "fixture"]);
        git(&repo, &["update-ref", "refs/heads/main", &head]);
        let workflow = repo.join("WORKFLOW.md");
        let worktrees = root.path().join("wt");
        fs::write(
            &workflow,
            format!(
                "---\ntracker:\n  kind: local\nworkspace:\n  root: {}\n  base_ref: refs/heads/main\npolling:\n  interval_seconds: 1\nverification:\n  commands:\n    - [/usr/bin/true]\n{config}---\n{{{{ issue.title }}}}\n",
                worktrees.display(),
            ),
        )
        .unwrap();
        let paths = ProjectPaths::resolve(Some(root.path().join("st"))).unwrap();
        Self {
            _root: root,
            repo,
            workflow,
            paths,
            state: Arc::default(),
        }
    }

    async fn start(&self, adapters: &[&str]) -> JoinHandle<anyhow::Result<()>> {
        let mut registry = AdapterRegistry::new();
        for &name in adapters {
            registry
                .register(Arc::new(ScriptedAdapter {
                    id: ProviderId::new(name).unwrap(),
                    config: None,
                    state: self.state.clone(),
                }))
                .unwrap();
        }
        let service = tokio::spawn(service::run_service_with_registry(
            self.paths.clone(),
            self.workflow.clone(),
            None,
            None,
            registry,
        ));
        timeout(Duration::from_secs(8), async {
            while !self.paths.socket_path.exists() && !service.is_finished() {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("service socket did not appear");
        assert!(
            !service.is_finished(),
            "service exited unexpectedly at startup"
        );
        service
    }

    async fn stop(&self, service: JoinHandle<anyhow::Result<()>>) {
        self.cli(&["stop", "--json"]).await;
        timeout(Duration::from_secs(10), service)
            .await
            .expect("service did not stop within timeout")
            .unwrap()
            .unwrap();
    }

    async fn cli(&self, args: &[&str]) -> String {
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_symphony"))
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .current_dir(&self.repo)
            .arg("--state-dir")
            .arg(&self.paths.state_dir)
            .args(args)
            .env_remove("SYMPHONY_ADVISORY_TOKEN_BUDGET")
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "symphony {args:?} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    }

    async fn json(&self, args: &[&str]) -> Value {
        serde_json::from_str(&self.cli(args).await).unwrap()
    }

    async fn add(&self, title: &str, extra: &[&str]) -> (String, String) {
        let mut args = vec!["task", "add", "--title", title, "--json"];
        args.extend_from_slice(extra);
        let resp = self.json(&args).await;
        let id = resp["task"]["id"].as_str().unwrap().to_owned();
        let identifier = resp["task"]["identifier"].as_str().unwrap().to_owned();
        (id, identifier)
    }

    async fn wait_for_provider_open(&self, provider: &str) {
        timeout(Duration::from_secs(10), async {
            while self.state.opened_count(provider) == 0 {
                sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("provider {provider} never opened"));
    }

    async fn wait_for_usage_total(&self, identifier: &str, expected_tokens: u64) -> Value {
        timeout(Duration::from_secs(10), async {
            loop {
                let view = self.json(&["task", "show", identifier, "--json"]).await;
                if view["usage_summary"]["known_total_tokens"] == expected_tokens {
                    return view;
                }
                sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!("task {identifier} did not record {expected_tokens} known tokens")
        })
    }

    async fn wait_for_unknown_usage(&self, identifier: &str) -> Value {
        timeout(Duration::from_secs(10), async {
            loop {
                let view = self.json(&["task", "show", identifier, "--json"]).await;
                if view["usage_summary"]["coverage"] == "unknown" {
                    return view;
                }
                sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("task {identifier} did not record unknown usage"))
    }

    async fn wait_for_route_ineligible(&self, identifier: &str, kind: &str) -> Value {
        timeout(Duration::from_secs(10), async {
            loop {
                let status = self.json(&["status", "--json"]).await;
                if let Some(routes) = status["route_diagnostics"].as_array()
                    && let Some(route) = routes
                        .iter()
                        .find(|r| r["identifier"] == identifier && r["ineligible_kind"] == kind)
                {
                    return route.clone();
                }
                sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("task {identifier} did not report route ineligible={kind}"))
    }
}

fn git(repo: &Path, args: &[&str]) -> String {
    let output = Command::new("/usr/bin/git")
        .current_dir(repo)
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn rate_limited_script(session_id: &str, message: &str) -> SessionScript {
    SessionScript {
        session_id: session_id.to_owned(),
        usage_events: vec![],
        rate_limit_event: None,
        outcome: SessionOutcomeScript::Fail(AgentError::RateLimited {
            reset_at: Some(Utc::now() + ChronoDuration::minutes(10)),
            message: message.to_owned(),
            limits: None,
        }),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pinned_route_rate_limit_launches_zero_alternatives() {
    let config = "agent:
  max_concurrent_agents: 2
providers:
  primary:
    command: [fixture-primary]
    account_class: local
    model: primary-model
    authorized: true
  alt_1:
    command: [fixture-alt1]
    account_class: local
    model: alt1-model
    authorized: true
routing:
  default_provider: primary
";
    let project = Project::new(config);
    project.state.push_session(
        "primary",
        rate_limited_script("primary-pinned-1", "primary rate limit reached"),
    );
    let service = project.start(&["primary", "alt_1"]).await;
    let (_task_id, identifier) = project.add("Pinned route rate limit", &[]).await;

    project
        .wait_for_route_ineligible(&identifier, "rate_limited")
        .await;
    // Allow an additional poll tick to confirm no alternative is ever prechecked or launched.
    sleep(Duration::from_millis(1200)).await;

    assert_eq!(project.state.opened_count("primary"), 1);
    assert_eq!(project.state.opened_count("alt_1"), 0);
    assert_eq!(
        project.state.discover_count("alt_1"),
        0,
        "pinned route must never precheck alternatives"
    );

    let status = project.json(&["status", "--json"]).await;
    let primary_status = status["provider_statuses"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["provider"] == "primary")
        .expect("primary provider status must be present");
    assert_eq!(primary_status["health"], "rate_limited");
    assert!(
        status["fallback_decisions"].is_null()
            || status["fallback_decisions"].as_array().unwrap().is_empty(),
        "pinned route must record no fallback decisions: {status}"
    );

    let task_view = project.json(&["task", "show", &identifier, "--json"]).await;
    assert!(
        task_view["fallback_decisions"].is_null()
            || task_view["fallback_decisions"]
                .as_array()
                .unwrap()
                .is_empty(),
        "task show must report no fallback decisions on pinned route"
    );

    project.stop(service).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ordered_repeatable_fallback_transfers_once_after_teardown() {
    let config = "agent:
  max_concurrent_agents: 2
providers:
  primary:
    command: [fixture-primary]
    account_class: local
    model: primary-model
    authorized: true
  alt_1:
    command: [fixture-alt1]
    account_class: local
    model: alt1-model
    authorized: true
  alt_2:
    command: [fixture-alt2]
    account_class: local
    model: alt2-model
    authorized: true
  unauth:
    command: [fixture-unauth]
    account_class: local
    model: unauth-model
routing:
  default_provider: primary
  fallback:
    alternatives: [alt_1, alt_2, unauth]
    on_failures: [rate_limited]
";

    let mut runs_summary = Vec::new();
    for run_idx in 0..2 {
        let project = Project::new(config);
        project.state.push_session(
            "primary",
            rate_limited_script("primary-sess-1", "primary quota window exhausted"),
        );
        project.state.push_session(
            "alt_1",
            SessionScript {
                session_id: "alt1-sess-2".to_owned(),
                usage_events: vec![],
                rate_limit_event: None,
                outcome: SessionOutcomeScript::Hold,
            },
        );

        let service = project
            .start(&["primary", "alt_1", "alt_2", "unauth"])
            .await;
        let (task_id, identifier) = project.add("Ordered fallback task", &[]).await;

        project.wait_for_provider_open("alt_1").await;
        let view = project.json(&["task", "show", &identifier, "--json"]).await;

        // Primary must close and publish a confirmed teardown receipt before alt_1 opens.
        let receipt_path = receipt_path_for_generation(
            &project.paths.receipts_dir,
            &TaskId::new(&task_id).unwrap(),
            1,
        )
        .unwrap();
        assert!(
            receipt_path.exists(),
            "run {run_idx}: primary teardown receipt must exist at {}",
            receipt_path.display()
        );
        let receipt_doc: TeardownReceiptDocument =
            serde_json::from_str(&fs::read_to_string(&receipt_path).unwrap()).unwrap();
        assert!(
            receipt_doc.group_disappeared,
            "run {run_idx}: primary teardown receipt must confirm group_disappeared"
        );

        let order = project.state.event_order();
        let primary_close_pos = order
            .iter()
            .position(|e| e == "close:primary:g1")
            .expect("primary close event must be recorded");
        let alt1_open_pos = order
            .iter()
            .position(|e| e == "open:alt_1:g2")
            .expect("alt_1 open event must be recorded");
        assert!(
            primary_close_pos < alt1_open_pos,
            "run {run_idx}: primary teardown must finish before alt_1 launches: {order:?}"
        );

        assert_eq!(project.state.opened_count("primary"), 1);
        assert_eq!(project.state.opened_count("alt_1"), 1);
        assert_eq!(project.state.opened_count("alt_2"), 0);
        assert_eq!(project.state.opened_count("unauth"), 0);
        assert_eq!(project.state.discover_count("unauth"), 0);

        let decisions = view["fallback_decisions"].as_array().unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0]["primary_provider"], "primary");
        assert_eq!(decisions[0]["trigger_class"], "rate_limited");
        assert_eq!(decisions[0]["chosen_route"]["provider"], "alt_1");
        assert_eq!(decisions[0]["exhausted"], false);

        runs_summary.push((
            project.state.discover_calls(),
            decisions[0]["primary_provider"]
                .as_str()
                .unwrap()
                .to_owned(),
            decisions[0]["chosen_route"]["provider"]
                .as_str()
                .unwrap()
                .to_owned(),
            decisions[0]["excluded_candidates"].clone(),
        ));

        project.stop(service).await;
    }

    assert_eq!(
        runs_summary[0], runs_summary[1],
        "repeated runs with identical inputs must produce identical evaluation order and chosen route"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_quota_auth_capability_exclusions_and_empty_eligible_set() {
    // Part 1: Shared-quota sibling, unauthorized, auth-failed, and capability-missing candidates
    // are excluded in order, selecting the independent-quota authorized alternative.
    let config_with_indep = "agent:
  max_concurrent_agents: 2
providers:
  primary:
    command: [fixture-primary]
    account_class: local
    model: primary-model
    authorized: true
    quota_group: shared_pool
  sibling:
    command: [fixture-sibling]
    account_class: local
    model: sibling-model
    authorized: true
    quota_group: shared_pool
  unauth:
    command: [fixture-unauth]
    account_class: local
    model: unauth-model
  auth_bad:
    command: [fixture-auth-bad]
    account_class: local
    model: auth-bad-model
    authorized: true
    quota_group: auth_pool
  cap_missing:
    command: [fixture-cap-missing]
    account_class: local
    model: cap-missing-model
    authorized: true
    quota_group: cap_pool
  indep:
    command: [fixture-indep]
    account_class: local
    model: indep-model
    authorized: true
    quota_group: indep_pool
routing:
  default_provider: primary
  fallback:
    alternatives: [sibling, unauth, auth_bad, cap_missing, indep]
    on_failures: [rate_limited]
";
    let project = Project::new(config_with_indep);
    project.state.set_discover(
        "auth_bad",
        DiscoverScript::AuthFailed("expired oauth token"),
    );
    project
        .state
        .set_discover("cap_missing", DiscoverScript::MissingCapability);
    project.state.push_session(
        "primary",
        rate_limited_script("primary-shared-1", "shared_pool quota exhausted"),
    );
    project.state.push_session(
        "indep",
        SessionScript {
            session_id: "indep-sess-2".to_owned(),
            usage_events: vec![],
            rate_limit_event: None,
            outcome: SessionOutcomeScript::Hold,
        },
    );

    let service = project
        .start(&[
            "primary",
            "sibling",
            "unauth",
            "auth_bad",
            "cap_missing",
            "indep",
        ])
        .await;
    let (_task_id, identifier) = project.add("Exclusion chain task", &[]).await;
    project.wait_for_provider_open("indep").await;
    let view = project.json(&["task", "show", &identifier, "--json"]).await;

    assert_eq!(project.state.opened_count("primary"), 1);
    assert_eq!(project.state.opened_count("indep"), 1);
    for never_opened in ["sibling", "unauth", "auth_bad", "cap_missing"] {
        assert_eq!(
            project.state.opened_count(never_opened),
            0,
            "{never_opened} must never be launched"
        );
    }
    assert_eq!(
        project.state.discover_count("sibling"),
        0,
        "sibling in shared_pool cooldown must be excluded without discovery"
    );
    assert_eq!(
        project.state.discover_count("unauth"),
        0,
        "unauthorized provider must be excluded without discovery"
    );

    let decisions = view["fallback_decisions"].as_array().unwrap();
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0]["chosen_route"]["provider"], "indep");
    let excluded: Vec<(&str, &str)> = decisions[0]["excluded_candidates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (c["provider"].as_str().unwrap(), c["kind"].as_str().unwrap()))
        .collect();
    assert_eq!(
        excluded,
        vec![
            ("sibling", "quota_cooldown"),
            ("unauth", "unauthorized"),
            ("auth_bad", "authentication_failed"),
            ("cap_missing", "missing_capability"),
        ],
        "exclusions must preserve evaluation order and exact ineligible kinds"
    );

    let status = project.json(&["status", "--json"]).await;
    assert!(
        status["active_quota_cooldowns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["quota_group"] == "shared_pool" && c["source_provider"] == "primary"),
        "shared_pool cooldown must be visible in status --json: {status}"
    );
    project.stop(service).await;

    // Part 2: Empty eligible set (no `indep` in alternatives) stops dispatch with visible
    // `fallback_exhausted` stop reason in both human-readable and JSON CLI output.
    let config_empty = config_with_indep.replace(
        "alternatives: [sibling, unauth, auth_bad, cap_missing, indep]",
        "alternatives: [sibling, unauth, auth_bad, cap_missing]",
    );
    let empty_project = Project::new(&config_empty);
    empty_project.state.set_discover(
        "auth_bad",
        DiscoverScript::AuthFailed("expired oauth token"),
    );
    empty_project
        .state
        .set_discover("cap_missing", DiscoverScript::MissingCapability);
    empty_project.state.push_session(
        "primary",
        rate_limited_script("primary-empty-1", "primary rate limited"),
    );

    let service = empty_project
        .start(&["primary", "sibling", "unauth", "auth_bad", "cap_missing"])
        .await;
    let (_task_id, identifier) = empty_project.add("Exhausted fallback task", &[]).await;

    let route = empty_project
        .wait_for_route_ineligible(&identifier, "fallback_exhausted")
        .await;
    assert!(
        route["reason"]
            .as_str()
            .unwrap()
            .contains("fallback exhausted"),
        "route diagnostic must explain exhaustion: {route}"
    );

    assert_eq!(empty_project.state.opened_count("primary"), 1);
    for never_opened in ["sibling", "unauth", "auth_bad", "cap_missing"] {
        assert_eq!(empty_project.state.opened_count(never_opened), 0);
    }

    let status_json = empty_project.json(&["status", "--json"]).await;
    assert!(
        status_json["exhausted_limits"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["kind"] == "fallback_exhausted" && e["identifier"] == identifier),
        "status --json must expose fallback_exhausted in exhausted_limits: {status_json}"
    );
    let task_json = empty_project
        .json(&["task", "show", &identifier, "--json"])
        .await;
    assert_eq!(task_json["route"]["ineligible_kind"], "fallback_exhausted");
    assert!(
        task_json["fallback_decisions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["exhausted"] == true && d["stop_reason"].is_string()),
        "task show --json must include exhausted fallback decision: {task_json}"
    );
    assert!(
        task_json["exhausted_limits"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["kind"] == "fallback_exhausted"),
        "task show --json must include fallback_exhausted in exhausted_limits: {task_json}"
    );

    let status_human = empty_project.cli(&["status"]).await;
    assert!(
        status_human.contains("fallback_exhausted") && status_human.contains("fallback exhausted"),
        "human status must show visible fallback_exhausted stop reason:\n{status_human}"
    );
    let task_human = empty_project.cli(&["task", "show", &identifier]).await;
    assert!(
        task_human.contains("fallback_exhausted") && task_human.contains("fallback exhausted"),
        "human task show must show visible fallback_exhausted stop reason:\n{task_human}"
    );

    empty_project.stop(service).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_between_attempts_usage_replay_unknown_usage_and_handoff_isolation() {
    let config = "agent:
  max_concurrent_agents: 2
  max_turns: 4
  max_task_turns: 10
  task_timeout_seconds: 900
  advisory_token_budget: 50000
providers:
  primary:
    command: [fixture-primary]
    account_class: local
    model: primary-model
    authorized: true
    quota_group: pool_a
  alt_known:
    command: [fixture-alt-known]
    account_class: local
    model: alt-known-model
    authorized: true
    quota_group: pool_b
  alt_unknown:
    command: [fixture-alt-unknown]
    account_class: local
    model: alt-unknown-model
    authorized: true
    quota_group: pool_c
routing:
  default_provider: primary
  fallback:
    alternatives: [alt_known]
    on_failures: [rate_limited]
";
    let project = Project::new(config);
    let reset_future = Utc::now() + ChronoDuration::minutes(15);

    // Run 1: primary emits cumulative usage (including a duplicate report) + advisory provider
    // limits, then fails with a rate limit containing secrets. `alt_known` hangs in `discover()`
    // so we stop the service strictly between primary's teardown-confirmed failure and alt_known's
    // dispatch.
    project
        .state
        .set_discover("alt_known", DiscoverScript::Hang);
    project.state.push_session(
        "primary",
        SessionScript {
            session_id: "primary-secret-session-99".to_owned(),
            usage_events: vec![
                (
                    "primary-secret-session-99".to_owned(),
                    UsageSnapshot {
                        input_tokens: Some(100),
                        output_tokens: Some(50),
                        total_tokens: Some(150),
                    },
                ),
                (
                    "primary-secret-session-99".to_owned(),
                    UsageSnapshot {
                        input_tokens: Some(100),
                        output_tokens: Some(50),
                        total_tokens: Some(150),
                    },
                ),
                (
                    "primary-secret-session-99".to_owned(),
                    UsageSnapshot {
                        input_tokens: Some(200),
                        output_tokens: Some(100),
                        total_tokens: Some(300),
                    },
                ),
            ],
            rate_limit_event: Some((
                Some(reset_future),
                "primary window reached".to_owned(),
                Some(ProviderLimitSnapshot {
                    windows: vec![ProviderLimitWindow {
                        name: "primary".to_owned(),
                        used_percent: Some(100.0),
                        window_duration_mins: Some(300),
                        resets_at: Some(reset_future),
                        status: Some("reached".to_owned()),
                    }],
                    plan_type: Some("plus".to_owned()),
                    advisory: true,
                    source: "fixture/rateLimits".to_owned(),
                    observed_at: Utc::now(),
                }),
            )),
            outcome: SessionOutcomeScript::Fail(AgentError::RateLimited {
                reset_at: Some(reset_future),
                message:
                    "429 Authorization: Bearer tok_super_secret_777 OPENAI_API_KEY=sk-proj-leak999"
                        .to_owned(),
                limits: None,
            }),
        },
    );

    let service1 = project
        .start(&["primary", "alt_known", "alt_unknown"])
        .await;
    let (task1_id, task1_ident) = project.add("Restart handoff and usage task", &[]).await;

    timeout(
        Duration::from_secs(10),
        project.state.hang_entered.notified(),
    )
    .await
    .expect("alt_known discovery did not start after primary teardown");
    assert_eq!(project.state.opened_count("primary"), 1);
    assert_eq!(project.state.closed_count("primary"), 1);
    assert_eq!(project.state.opened_count("alt_known"), 0);

    project.stop(service1).await;

    // Run 2 (service restart on same state_dir): allow `alt_known` to succeed, emit cumulative +
    // replayed + out-of-order usage events, and reach HumanReview.
    project.state.set_discover("alt_known", DiscoverScript::Ok);
    project.state.push_session(
        "alt_known",
        SessionScript {
            session_id: "alt-known-sess-2".to_owned(),
            usage_events: vec![
                (
                    "alt-known-sess-2".to_owned(),
                    UsageSnapshot {
                        input_tokens: Some(80),
                        output_tokens: Some(40),
                        total_tokens: Some(120),
                    },
                ),
                (
                    "alt-known-sess-2".to_owned(),
                    UsageSnapshot {
                        input_tokens: Some(80),
                        output_tokens: Some(40),
                        total_tokens: Some(120),
                    },
                ),
                (
                    "alt-known-sess-2".to_owned(),
                    UsageSnapshot {
                        input_tokens: Some(120),
                        output_tokens: Some(60),
                        total_tokens: Some(180),
                    },
                ),
                (
                    "alt-known-sess-2".to_owned(),
                    UsageSnapshot {
                        input_tokens: Some(80),
                        output_tokens: Some(40),
                        total_tokens: Some(120),
                    },
                ),
            ],
            rate_limit_event: None,
            outcome: SessionOutcomeScript::Hold,
        },
    );

    let service2 = project
        .start(&["primary", "alt_known", "alt_unknown"])
        .await;
    project.wait_for_provider_open("alt_known").await;
    project.wait_for_usage_total(&task1_ident, 480).await;

    // Assert zero duplicate launch of primary or alt_known across restart.
    assert_eq!(project.state.opened_count("primary"), 1);
    assert_eq!(project.state.opened_count("alt_known"), 1);

    // Assert handoff to alt_known leaks no prior session ID or secret.
    let alt_turn = project
        .state
        .turns()
        .into_iter()
        .find(|t| t.provider.as_str() == "alt_known")
        .expect("alt_known turn must be recorded");
    let feedback = alt_turn
        .controller_feedback
        .as_deref()
        .expect("alt_known must receive bounded redacted handoff feedback");
    assert!(
        feedback.contains("[REDACTED]"),
        "handoff feedback must redact secrets: {feedback}"
    );
    assert!(
        !feedback.contains("primary-secret-session-99"),
        "handoff must not leak prior provider session ID: {feedback}"
    );
    assert!(
        !feedback.contains("tok_super_secret_777") && !feedback.contains("sk-proj-leak999"),
        "handoff must not leak secrets: {feedback}"
    );
    assert!(!alt_turn.prompt.contains("primary-secret-session-99"));

    // Add a second task explicitly routed to an unknown-usage provider (`alt_unknown`).
    project.state.push_session(
        "alt_unknown",
        SessionScript {
            session_id: "alt-unknown-sess-1".to_owned(),
            usage_events: vec![("alt-unknown-sess-1".to_owned(), UsageSnapshot::unknown())],
            rate_limit_event: None,
            outcome: SessionOutcomeScript::Hold,
        },
    );
    let (_task2_id, task2_ident) = project
        .add(
            "Unknown usage provider task",
            &["--provider", "alt_unknown"],
        )
        .await;
    project.wait_for_unknown_usage(&task2_ident).await;

    project.stop(service2).await;

    // Replay cumulative usage events across restart directly against the persisted SQLite journal
    // and assert zero duplicate token charge in per-task, per-provider, and per-quota-group rollups.
    {
        let db = ProjectDb::open(&project.paths.db_path).unwrap();
        let journal = Journal::new(db).unwrap();
        let tracker_id = TrackerId::new("local").unwrap();
        let tid = TaskId::new(&task1_id).unwrap();
        let primary_id = ProviderId::new("primary").unwrap();
        let alt_known_id = ProviderId::new("alt_known").unwrap();
        let pool_a: QuotaGroupId = "pool_a".parse().unwrap();
        let pool_b: QuotaGroupId = "pool_b".parse().unwrap();
        let now = Utc::now();

        journal
            .record_routed_thread_usage(
                &tracker_id,
                &tid,
                "primary-secret-session-99",
                UsageSnapshot {
                    input_tokens: Some(200),
                    output_tokens: Some(100),
                    total_tokens: Some(300),
                },
                Some((&primary_id, Some(&pool_a))),
                now,
            )
            .await
            .unwrap();
        journal
            .record_routed_thread_usage(
                &tracker_id,
                &tid,
                "alt-known-sess-2",
                UsageSnapshot {
                    input_tokens: Some(120),
                    output_tokens: Some(60),
                    total_tokens: Some(180),
                },
                Some((&alt_known_id, Some(&pool_b))),
                now,
            )
            .await
            .unwrap();
    }

    // Verify per-task, per-provider, per-quota-group usage, unknown usage, and enforced vs advisory
    // budgets in both JSON and human-readable CLI output.
    let task1_json = project
        .json(&["task", "show", &task1_ident, "--json"])
        .await;
    assert_eq!(task1_json["usage_summary"]["coverage"], "complete");
    assert_eq!(task1_json["usage_summary"]["known_total_tokens"], 480);
    assert_eq!(task1_json["usage_summary"]["display"], "480 tokens");

    let task2_json = project
        .json(&["task", "show", &task2_ident, "--json"])
        .await;
    assert_eq!(task2_json["usage_summary"]["coverage"], "unknown");
    assert_eq!(task2_json["usage_summary"]["display"], "unknown");
    let task2_human = project.cli(&["task", "show", &task2_ident]).await;
    assert!(
        task2_human.contains("usage: unknown (coverage=unknown"),
        "unknown-usage task must report unknown:\n{task2_human}"
    );
    assert!(
        !task2_human.contains("usage: 0 tokens"),
        "unknown-usage task must never report 0 tokens:\n{task2_human}"
    );

    let status_json = project.json(&["status", "--json"]).await;
    assert_eq!(status_json["total_usage"]["coverage"], "partial");
    assert_eq!(status_json["total_usage"]["known_total_tokens"], 480);
    assert_eq!(
        status_json["total_usage"]["display"],
        "480 known (+ unknown)"
    );

    let by_provider = status_json["usage_by_provider"].as_array().unwrap();
    let p_primary = by_provider
        .iter()
        .find(|p| p["provider"] == "primary")
        .unwrap();
    assert_eq!(p_primary["usage"]["known_total_tokens"], 300);
    assert_eq!(p_primary["usage"]["coverage"], "complete");
    let p_alt_known = by_provider
        .iter()
        .find(|p| p["provider"] == "alt_known")
        .unwrap();
    assert_eq!(p_alt_known["usage"]["known_total_tokens"], 180);
    assert_eq!(p_alt_known["usage"]["coverage"], "complete");
    let p_alt_unknown = by_provider
        .iter()
        .find(|p| p["provider"] == "alt_unknown")
        .unwrap();
    assert_eq!(p_alt_unknown["usage"]["coverage"], "unknown");
    assert_eq!(p_alt_unknown["usage"]["display"], "unknown");

    let by_group = status_json["usage_by_quota_group"].as_array().unwrap();
    let g_a = by_group
        .iter()
        .find(|g| g["quota_group"] == "pool_a")
        .unwrap();
    assert_eq!(g_a["usage"]["known_total_tokens"], 300);
    let g_b = by_group
        .iter()
        .find(|g| g["quota_group"] == "pool_b")
        .unwrap();
    assert_eq!(g_b["usage"]["known_total_tokens"], 180);
    let g_c = by_group
        .iter()
        .find(|g| g["quota_group"] == "pool_c")
        .unwrap();
    assert_eq!(g_c["usage"]["coverage"], "unknown");
    assert_eq!(g_c["usage"]["display"], "unknown");

    // Enforced ceilings vs advisory budgets and advisory provider limits.
    let budgets = status_json["budgets"].as_array().unwrap();
    assert!(
        budgets
            .iter()
            .any(|b| b["name"] == "max_concurrent_agents" && b["enforcement"] == "enforced")
    );
    assert!(
        budgets
            .iter()
            .any(|b| b["name"] == "max_task_turns" && b["enforcement"] == "enforced")
    );
    assert!(
        budgets
            .iter()
            .any(|b| b["name"] == "task_timeout_seconds" && b["enforcement"] == "enforced")
    );
    assert!(budgets.iter().any(|b| {
        b["name"] == "advisory_token_budget"
            && b["enforcement"] == "advisory"
            && b["limit"] == 50_000
    }));
    assert!(
        budgets
            .iter()
            .any(|b| b["name"] == "provider_reported_limits" && b["enforcement"] == "advisory")
    );

    let status_human = project.cli(&["status"]).await;
    assert!(status_human.contains("480 known (+ unknown)"));
    assert!(status_human.contains("[enforced] max_concurrent_agents:"));
    assert!(status_human.contains("[enforced] max_task_turns:"));
    assert!(status_human.contains("[enforced] task_timeout_seconds:"));
    assert!(status_human.contains("[advisory] advisory_token_budget:"));
    assert!(status_human.contains("[advisory] provider_reported_limits:"));
    assert!(status_human.contains("advisory_limits (advisory): primary=100.0%"));
}

#[tokio::test]
async fn discovery_unsupported_error_triggers_on_failures_unsupported_fallback() {
    let config = "\
providers:
  primary:
    command: [fixture-primary]
    account_class: local
    model: nonexistent-model
    authorized: true
  alt_1:
    command: [fixture-alt1]
    account_class: local
    model: alt1-model
    authorized: true
routing:
  default_provider: primary
  fallback:
    alternatives: [alt_1]
    on_failures: [unsupported]
";

    let project = Project::new(config);
    project.state.set_discover(
        "primary",
        DiscoverScript::Unsupported("configured model `nonexistent-model` is not offered"),
    );
    project.state.push_session(
        "alt_1",
        SessionScript {
            session_id: "alt1-sess-1".to_owned(),
            usage_events: vec![],
            rate_limit_event: None,
            outcome: SessionOutcomeScript::Hold,
        },
    );

    let service = project.start(&["primary", "alt_1"]).await;
    let (_task_id, identifier) = project
        .add("Unsupported model discovery fallback task", &[])
        .await;

    project.wait_for_provider_open("alt_1").await;
    let view = project.json(&["task", "show", &identifier, "--json"]).await;
    let decisions = view["fallback_decisions"].as_array().unwrap();
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0]["primary_provider"], "primary");
    assert_eq!(decisions[0]["trigger_class"], "unsupported");
    assert_eq!(decisions[0]["chosen_route"]["provider"], "alt_1");
    assert_eq!(decisions[0]["exhausted"], false);

    project.stop(service).await;
}
