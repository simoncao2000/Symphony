#![forbid(unsafe_code)]

// Reuse the CLI composition with an in-process registry. The executable always uses its own registry.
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
#[path = "../src/worker.rs"]
mod worker;

use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use project::ProjectPaths;
use serde_json::Value;
use symphony_core::{
    AccountObservation, AdapterBuildContext, AdapterRegistry, Agent, AgentError, AgentFactory,
    Availability, BoxFuture, CapabilityStatus, ModelCapability, ProviderCapabilities,
    ProviderConfig, ProviderId, RunContext, Session, SessionEvent, TurnInput, TurnOutcome,
};
use tempfile::{TempDir, tempdir};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

type Opened = Arc<Mutex<Vec<(String, ProviderId)>>>;

#[derive(Default)]
struct Discovery {
    calls: Mutex<Vec<(String, String)>>,
    hang_model: Option<&'static str>,
    release: Option<Arc<Semaphore>>,
    transient_model: Option<&'static str>,
    beta_executable_missing: AtomicBool,
    dropped: AtomicUsize,
}

impl Discovery {
    fn total_calls(&self) -> usize {
        self.calls.lock().unwrap().len()
    }

    fn count(&self, provider: &str, model: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(p, m)| p == provider && m == model)
            .count()
    }

    async fn wait_for(&self, provider: &str, model: &str) {
        timeout(Duration::from_secs(5), async {
            while self.count(provider, model) == 0 {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("discovery never started");
    }
}

struct DiscoveryDrop<'a>(&'a AtomicUsize);

impl Drop for DiscoveryDrop<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct ScriptedAdapter {
    id: ProviderId,
    config: Option<ProviderConfig>,
    opened: Opened,
    unavailable: bool,
    discovery: Arc<Discovery>,
}

impl AgentFactory for ScriptedAdapter {
    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn validate_static_policy(&self, _: &ProviderConfig) -> Result<(), AgentError> {
        Ok(())
    }

    fn validate_runtime(&self, _: &ProviderConfig) -> Result<(), AgentError> {
        if self.unavailable
            || (self.id.as_str() == "beta"
                && self
                    .discovery
                    .beta_executable_missing
                    .load(Ordering::SeqCst))
        {
            return Err(AgentError::Unsupported {
                message: "scripted executable unavailable".into(),
            });
        }
        Ok(())
    }

    fn build(&self, context: AdapterBuildContext) -> Result<Box<dyn Agent>, AgentError> {
        Ok(Box::new(Self {
            id: self.id.clone(),
            config: Some(context.provider_config),
            opened: self.opened.clone(),
            unavailable: self.unavailable,
            discovery: self.discovery.clone(),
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
            let model = config.model.as_str();
            self.discovery
                .calls
                .lock()
                .unwrap()
                .push((self.id.to_string(), model.to_owned()));
            if self.discovery.hang_model == Some(model) {
                let _drop = DiscoveryDrop(&self.discovery.dropped);
                if let Some(release) = &self.discovery.release {
                    assert!(release.acquire().await.is_err());
                } else {
                    std::future::pending::<()>().await;
                }
            }
            if self.discovery.transient_model == Some(model) {
                return Err(AgentError::Transient {
                    message: "scripted transient discovery failure".into(),
                });
            }
            Ok(Availability {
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
            })
        })
    }

    fn open(&self, context: RunContext) -> BoxFuture<'_, Result<Box<dyn Session>, AgentError>> {
        Box::pin(async move {
            let config = self.config.as_ref().unwrap();
            assert_eq!(context.execution.provider, self.id);
            assert_eq!(context.execution.model, config.model);
            assert_eq!(context.execution.account_class, config.account_class);
            assert_eq!(context.execution.effort, config.effort);
            assert_eq!(context.execution.profile, config.profile);
            self.opened
                .lock()
                .unwrap()
                .push((context.identifier.clone(), self.id.clone()));
            let events = VecDeque::from([SessionEvent::ThreadStarted {
                thread_id: context.identifier.clone(),
            }]);
            Ok(Box::new(HeldSession { context, events }) as Box<dyn Session>)
        })
    }
}

struct HeldSession {
    context: RunContext,
    events: VecDeque<SessionEvent>,
}

impl Session for HeldSession {
    fn session_id(&self) -> &str {
        &self.context.identifier
    }

    fn generation(&self) -> u64 {
        self.context.generation
    }

    fn start_turn(&mut self, input: TurnInput) -> BoxFuture<'_, Result<String, AgentError>> {
        Box::pin(async {
            self.events.push_back(SessionEvent::TurnStarted {
                thread_id: self.context.identifier.clone(),
                turn_id: "held-turn".into(),
            });
            if let TurnInput::Initial {
                prompt,
                controller_feedback,
            } = input
                && prompt.trim() == "Require approval"
            {
                if self.context.native_approval.is_some() {
                    let guidance = controller_feedback.unwrap();
                    assert!(guidance.contains("Fixture cleanup requests approval"));
                    assert!(!guidance.contains("SUPERVISED:PLAN"));
                } else {
                    // This session keeps the default `decline_approval` (Unsupported), so even
                    // Auto mode falls back to pausing for a human.
                    self.events.push_back(SessionEvent::ApprovalRequested {
                        request_id: "scripted-permission".into(),
                        detail: "Fixture cleanup requests approval".into(),
                        fingerprint: Some(
                            symphony_core::WorkflowDigest::from_bytes(b"fixture cleanup")
                                .to_string(),
                        ),
                    });
                }
            }
            Ok("held-turn".into())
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
                thread_id: self.context.identifier.clone(),
                turn_id: "held-turn".into(),
                outcome: TurnOutcome::Interrupted {
                    reason: "fixture stopped".into(),
                },
            });
            Ok(())
        })
    }

    fn close<'a>(self: Box<Self>) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(async { Ok(()) })
    }
}

struct Project {
    _root: TempDir,
    repo: PathBuf,
    workflow: PathBuf,
    paths: ProjectPaths,
    opened: Opened,
    discovery: Arc<Discovery>,
}

impl Project {
    fn new(config: &str) -> Self {
        Self::with_slots(config, 5)
    }

    fn with_slots(config: &str, slots: u32) -> Self {
        let root = tempdir().unwrap();
        let repo = root.path().join("repo");
        fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        let tree = git(&repo, &["write-tree"]);
        let head = git(&repo, &["commit-tree", &tree, "-m", "fixture"]);
        git(&repo, &["update-ref", "refs/heads/main", &head]);
        let workflow = repo.join("WORKFLOW.md");
        let worktrees = root.path().join("worktrees");
        fs::write(&workflow, format!(
            "---\ntracker:\n  kind: local\nworkspace:\n  root: {}\n  base_ref: refs/heads/main\npolling:\n  interval_seconds: 1\nagent:\n  max_concurrent_agents: {slots}\nverification:\n  commands:\n    - [/usr/bin/true]\n{config}---\n{{{{ issue.title }}}}\n",
            worktrees.display(),
        )).unwrap();
        let paths = ProjectPaths::resolve(Some(root.path().join("state"))).unwrap();
        Self {
            _root: root,
            repo,
            workflow,
            paths,
            opened: Opened::default(),
            discovery: Arc::default(),
        }
    }

    async fn start(&self, adapters: &[(&str, bool)]) -> JoinHandle<anyhow::Result<()>> {
        let mut registry = AdapterRegistry::new();
        for &(name, unavailable) in adapters {
            registry
                .register(Arc::new(ScriptedAdapter {
                    id: ProviderId::new(name).unwrap(),
                    config: None,
                    opened: self.opened.clone(),
                    unavailable,
                    discovery: self.discovery.clone(),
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
        .unwrap();
        assert!(!service.is_finished(), "service stopped at startup");
        service
    }

    async fn stop(&self, service: JoinHandle<anyhow::Result<()>>) {
        self.cli(&["stop", "--json"]).await;
        timeout(Duration::from_secs(10), service)
            .await
            .unwrap()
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
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    }

    async fn json(&self, args: &[&str]) -> Value {
        serde_json::from_str(&self.cli(args).await).unwrap()
    }

    async fn add(&self, title: &str, route: &[&str]) -> String {
        let mut args = vec!["task", "add", "--title", title, "--json"];
        args.extend_from_slice(route);
        self.json(&args).await["task"]["identifier"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    async fn wait_for_open(&self, id: &str, provider: &str) {
        timeout(Duration::from_secs(8), async {
            loop {
                if let Some((_, observed)) = self
                    .opened
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|(task, _)| task == id)
                {
                    assert_eq!(observed.as_str(), provider);
                    return;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("selected adapter did not start");
    }

    async fn wait_for_journal_state(&self, task: &str, state: &str) -> Value {
        timeout(Duration::from_secs(8), async {
            loop {
                let view = self.json(&["task", "show", task, "--json"]).await;
                if view["journal_state"] == state {
                    return view;
                }
                sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("task {task} did not reach {state}"))
    }

    async fn assert_ineligible(&self, task: &str, provider: &str, kind: &str, detail: &str) {
        let status_route = timeout(Duration::from_secs(8), async {
            loop {
                let status = self.json(&["status", "--json"]).await;
                if let Some(routes) = status["route_diagnostics"].as_array()
                    && let Some(route) = routes.iter().find(|route| route["identifier"] == task)
                {
                    return route.clone();
                }
                sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .expect("status did not report the route");
        assert_eq!(status_route["provider"], provider);
        assert_eq!(status_route["ineligible_kind"], kind);
        assert!(status_route["reason"].as_str().unwrap().contains(detail));
        let view = self.json(&["task", "show", task, "--json"]).await;
        assert_eq!(view["route"], status_route);
        assert_eq!(view["journal_state"], "Queued");
        for output in [
            self.cli(&["status"]).await,
            self.cli(&["task", "show", task]).await,
        ] {
            assert!(
                output.contains(task) && output.contains(kind) && output.contains(detail),
                "{output}"
            );
        }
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

const ROUTED: &str = "providers:
  alpha:
    command: [fixture-alpha]
    account_class: local
    model: alpha-model
    authorized: true
    max_concurrent_agents: 2
  beta:
    command: [fixture-beta]
    account_class: local
    model: beta-model
    authorized: true
    max_concurrent_agents: 1
routing:
  default_provider: alpha
  categories:
    docs: beta
";

#[tokio::test(flavor = "multi_thread")]
async fn routes_and_capacity_through_the_cli() {
    let project = Project::new(ROUTED);
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    let default = project.add("Project default", &[]).await;
    let category = project.add("Category match", &["--category", "docs"]).await;
    for (task, provider, rule) in [
        (default, "alpha", "project_default"),
        (category, "beta", "category_route"),
    ] {
        project.wait_for_open(&task, provider).await;
        let view = project.json(&["task", "show", &task, "--json"]).await;
        assert_eq!(view["route"]["matched_rule"]["rule"], rule);
    }
    let beta_discoveries = project.discovery.count("beta", "beta-model");
    let capped = project.add("Capacity", &["--category", "docs"]).await;
    project
        .assert_ineligible(&capped, "beta", "at_capacity", "at capacity")
        .await;
    assert_eq!(
        project.json(&["task", "show", &capped, "--json"]).await["route"]["matched_rule"]["rule"],
        "category_route"
    );
    assert_eq!(
        project.discovery.count("beta", "beta-model"),
        beta_discoveries,
        "at_capacity category route must not trigger discovery"
    );
    assert!(
        !project
            .opened
            .lock()
            .unwrap()
            .iter()
            .any(|(task, _)| task == &capped)
    );

    let override_task = project
        .add(
            "Task override",
            &["--category", "docs", "--provider", "alpha"],
        )
        .await;
    project.wait_for_open(&override_task, "alpha").await;
    let view = project
        .json(&["task", "show", &override_task, "--json"])
        .await;
    assert_eq!(view["route"]["matched_rule"]["rule"], "task_selection");

    // alpha now has 2/2 active workers; verify per-provider at_capacity for both project_default
    // and task_selection routes without running additional discovery.
    let alpha_discoveries = project.discovery.count("alpha", "alpha-model");
    let capped_default = project.add("Default capacity", &[]).await;
    let capped_override = project
        .add(
            "Override capacity",
            &["--category", "docs", "--provider", "alpha"],
        )
        .await;
    for (task, rule) in [
        (&capped_default, "project_default"),
        (&capped_override, "task_selection"),
    ] {
        project
            .assert_ineligible(task, "alpha", "at_capacity", "at capacity")
            .await;
        assert_eq!(
            project.json(&["task", "show", task, "--json"]).await["route"]["matched_rule"]["rule"],
            rule
        );
        assert!(
            !project
                .opened
                .lock()
                .unwrap()
                .iter()
                .any(|(opened_task, _)| opened_task == task)
        );
    }
    assert_eq!(
        project.discovery.count("alpha", "alpha-model"),
        alpha_discoveries,
        "at_capacity project_default and task_selection routes must not trigger discovery"
    );

    project.stop(service).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn at_capacity_skips_discovery_for_all_route_kinds() {
    // 1. Fill global capacity with alpha; never-discovered beta must stay at 0 discover() calls
    //    for both category_route and task_selection.
    let project = Project::new(ROUTED);
    let workflow = fs::read_to_string(&project.workflow)
        .unwrap()
        .replace("max_concurrent_agents: 5", "max_concurrent_agents: 1");
    fs::write(&project.workflow, workflow).unwrap();
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    let active = project.add("Fill global slot on alpha", &[]).await;
    project.wait_for_open(&active, "alpha").await;
    assert_eq!(project.discovery.count("beta", "beta-model"), 0);

    let cat_capped = project
        .add("Capped category on beta", &["--category", "docs"])
        .await;
    let override_capped = project
        .add("Capped override on beta", &["--provider", "beta"])
        .await;
    for (task, rule) in [
        (&cat_capped, "category_route"),
        (&override_capped, "task_selection"),
    ] {
        project
            .assert_ineligible(task, "beta", "at_capacity", "global concurrency")
            .await;
        assert_eq!(
            project.json(&["task", "show", task, "--json"]).await["route"]["matched_rule"]["rule"],
            rule
        );
    }
    assert_eq!(
        project.discovery.count("beta", "beta-model"),
        0,
        "at_capacity category_route and task_selection must never call discover()"
    );
    assert_eq!(project.opened.lock().unwrap().len(), 1);
    project.stop(service).await;

    // 2. Fill global capacity with beta; never-discovered alpha must stay at 0 discover() calls
    //    for project_default.
    let project = Project::new(ROUTED);
    let workflow = fs::read_to_string(&project.workflow)
        .unwrap()
        .replace("max_concurrent_agents: 5", "max_concurrent_agents: 1");
    fs::write(&project.workflow, workflow).unwrap();
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    let active = project
        .add("Fill global slot on beta", &["--category", "docs"])
        .await;
    project.wait_for_open(&active, "beta").await;
    assert_eq!(project.discovery.count("alpha", "alpha-model"), 0);

    let default_capped = project.add("Capped default on alpha", &[]).await;
    project
        .assert_ineligible(
            &default_capped,
            "alpha",
            "at_capacity",
            "global concurrency",
        )
        .await;
    assert_eq!(
        project
            .json(&["task", "show", &default_capped, "--json"])
            .await["route"]["matched_rule"]["rule"],
        "project_default"
    );
    assert_eq!(
        project.discovery.count("alpha", "alpha-model"),
        0,
        "at_capacity project_default must never call discover()"
    );
    assert_eq!(project.opened.lock().unwrap().len(), 1);
    project.stop(service).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unauthorized_and_unavailable_routes_remain_queued() {
    // 1. Unauthorized across project_default, category_route, and task_selection:
    //    neither open() nor discover() may run.
    let unauthorized_alpha = ROUTED.replace(
        "model: alpha-model\n    authorized: true",
        "model: alpha-model",
    );
    let project = Project::new(&unauthorized_alpha);
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    let default_task = project.add("Unauthorized default", &[]).await;
    project
        .assert_ineligible(&default_task, "alpha", "unauthorized", "unauthorized")
        .await;
    assert_eq!(
        project
            .json(&["task", "show", &default_task, "--json"])
            .await["route"]["matched_rule"]["rule"],
        "project_default"
    );
    assert!(project.opened.lock().unwrap().is_empty());
    assert_eq!(
        project.discovery.total_calls(),
        0,
        "unauthorized project_default must not call discover()"
    );
    project.stop(service).await;

    let unauthorized_beta = ROUTED.replace(
        "model: beta-model\n    authorized: true",
        "model: beta-model",
    );
    let project = Project::new(&unauthorized_beta);
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    let cat_task = project
        .add("Unauthorized category", &["--category", "docs"])
        .await;
    let override_task = project
        .add("Unauthorized override", &["--provider", "beta"])
        .await;
    for (task, rule) in [
        (&cat_task, "category_route"),
        (&override_task, "task_selection"),
    ] {
        project
            .assert_ineligible(task, "beta", "unauthorized", "unauthorized")
            .await;
        assert_eq!(
            project.json(&["task", "show", task, "--json"]).await["route"]["matched_rule"]["rule"],
            rule
        );
    }
    assert!(project.opened.lock().unwrap().is_empty());
    assert_eq!(
        project.discovery.total_calls(),
        0,
        "unauthorized category_route and task_selection must not call discover()"
    );
    project.stop(service).await;

    // 2. Runtime unavailable across project_default, category_route, and task_selection.
    let project_default_unavail = Project::new(ROUTED);
    let service = project_default_unavail
        .start(&[("alpha", true), ("beta", false)])
        .await;
    let task = project_default_unavail
        .add("Unavailable default", &[])
        .await;
    project_default_unavail
        .assert_ineligible(
            &task,
            "alpha",
            "unavailable",
            "scripted executable unavailable",
        )
        .await;
    assert_eq!(
        project_default_unavail
            .json(&["task", "show", &task, "--json"])
            .await["route"]["matched_rule"]["rule"],
        "project_default"
    );
    assert!(project_default_unavail.opened.lock().unwrap().is_empty());
    assert_eq!(project_default_unavail.discovery.total_calls(), 0);
    project_default_unavail.stop(service).await;

    let project = Project::new(ROUTED);
    let service = project.start(&[("alpha", false), ("beta", true)]).await;
    let cat_task = project
        .add("Unavailable category", &["--category", "docs"])
        .await;
    let override_task = project
        .add("Unavailable override", &["--provider", "beta"])
        .await;
    for (task, rule) in [
        (&cat_task, "category_route"),
        (&override_task, "task_selection"),
    ] {
        project
            .assert_ineligible(
                task,
                "beta",
                "unavailable",
                "scripted executable unavailable",
            )
            .await;
        assert_eq!(
            project.json(&["task", "show", task, "--json"]).await["route"]["matched_rule"]["rule"],
            rule
        );
    }
    assert!(project.opened.lock().unwrap().is_empty());
    assert_eq!(project.discovery.total_calls(), 0);
    project.stop(service).await;

    // 3. Unregistered adapter across project_default, category_route, and task_selection.
    let unregistered_default = Project::new(ROUTED);
    let service = unregistered_default.start(&[("beta", false)]).await;
    let task = unregistered_default.add("Unregistered default", &[]).await;
    unregistered_default
        .assert_ineligible(&task, "alpha", "unavailable", "no adapter registered")
        .await;
    assert_eq!(
        unregistered_default
            .json(&["task", "show", &task, "--json"])
            .await["route"]["matched_rule"]["rule"],
        "project_default"
    );
    assert!(unregistered_default.opened.lock().unwrap().is_empty());
    assert_eq!(unregistered_default.discovery.total_calls(), 0);
    unregistered_default.stop(service).await;

    let unregistered = Project::new(ROUTED);
    let service = unregistered.start(&[("alpha", false)]).await;
    let task = unregistered
        .add("Unregistered category", &["--category", "docs"])
        .await;
    let override_task = unregistered
        .add("Unregistered override", &["--provider", "beta"])
        .await;
    for (t, rule) in [
        (&task, "category_route"),
        (&override_task, "task_selection"),
    ] {
        unregistered
            .assert_ineligible(t, "beta", "unavailable", "no adapter registered")
            .await;
        assert_eq!(
            unregistered.json(&["task", "show", t, "--json"]).await["route"]["matched_rule"]["rule"],
            rule
        );
    }
    assert!(unregistered.opened.lock().unwrap().is_empty());
    assert_eq!(unregistered.discovery.total_calls(), 0);
    unregistered.stop(service).await;

    let offline_task = unregistered.json(&["task", "show", &task, "--json"]).await;
    assert!(offline_task["journal"].is_null());
    assert_eq!(offline_task["route"]["ineligible_kind"], "unavailable");
    let offline_status = unregistered.json(&["status", "--json"]).await;
    assert_eq!(
        offline_status["route_diagnostics"][0],
        offline_task["route"]
    );

    let preflight = project.json(&["preflight", "--json"]).await;
    assert!(
        preflight["providers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|provider| provider["reason"] == "no adapter registered")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_refuses_changes_to_the_pinned_route() {
    let project = Project::new(ROUTED);
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    let task = project.add("Pinned", &[]).await;
    project.wait_for_open(&task, "alpha").await;
    project.stop(service).await;
    project.opened.lock().unwrap().clear();

    let config = fs::read_to_string(&project.workflow)
        .unwrap()
        .replace("model: alpha-model", "model: changed-model")
        .replace("default_provider: alpha", "default_provider: beta");
    fs::write(&project.workflow, config).unwrap();
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    project
        .assert_ineligible(&task, "alpha", "unauthorized", "pinned model")
        .await;
    let view = project.json(&["task", "show", &task, "--json"]).await;
    assert_eq!(view["journal"]["pinned_route"]["model"], "alpha-model");
    assert!(project.opened.lock().unwrap().is_empty());
    let retried = project.json(&["task", "retry", &task, "--json"]).await;
    assert!(retried["journal"]["pinned_route"].is_null());
    assert!(
        view["route"]["reason"]
            .as_str()
            .unwrap()
            .contains("task retry")
    );
    project.wait_for_open(&task, "beta").await;
    let view = project.json(&["task", "show", &task, "--json"]).await;
    assert_eq!(view["journal"]["pinned_route"]["model"], "beta-model");
    project.stop(service).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discovery_hung_provider_does_not_hold_scheduler() {
    let mut project = Project::new(ROUTED);
    Arc::get_mut(&mut project.discovery).unwrap().hang_model = Some("beta-model");
    let canceled = project
        .add("Cancel while discovering", &["--category", "docs"])
        .await;
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    project.discovery.wait_for("beta", "beta-model").await;
    timeout(Duration::from_secs(2), project.json(&["status", "--json"]))
        .await
        .expect("status waited for hung discovery");
    let canceled = timeout(
        Duration::from_secs(2),
        project.json(&["task", "cancel", &canceled, "--json"]),
    )
    .await
    .expect("cancel waited for hung discovery");
    assert_eq!(canceled["journal_state"], "Canceled");
    project
        .add("Also waits for beta", &["--category", "docs"])
        .await;
    project
        .add("Third beta task", &["--category", "docs"])
        .await;
    let ready = project.add("Ready on alpha", &[]).await;
    project.wait_for_open(&ready, "alpha").await;
    assert_eq!(project.discovery.count("beta", "beta-model"), 1);
    assert_eq!(project.discovery.dropped.load(Ordering::SeqCst), 0);
    project.stop(service).await;
    assert_eq!(project.discovery.dropped.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discovery_transient_failure_cools_down_across_candidates() {
    let mut project = Project::new(ROUTED);
    Arc::get_mut(&mut project.discovery)
        .unwrap()
        .transient_model = Some("beta-model");
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    let first = project.add("First beta", &["--category", "docs"]).await;
    let second = project.add("Second beta", &["--category", "docs"]).await;
    for task in [&first, &second] {
        project
            .assert_ineligible(task, "beta", "unavailable", "scripted transient")
            .await;
    }
    assert_eq!(
        project.discovery.count("beta", "beta-model"),
        1,
        "discovery ignored provider cooldown"
    );
    project.stop(service).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_executable_is_rediscovered_after_cooldown() {
    let project = Project::new(ROUTED);
    let workflow = fs::read_to_string(&project.workflow).unwrap();
    fs::write(
        &project.workflow,
        workflow.replace("agent:\n", "agent:\n  retry_base_backoff_seconds: 4\n"),
    )
    .unwrap();
    let missing = &project.discovery.beta_executable_missing;
    missing.store(true, Ordering::SeqCst);
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    let task = project
        .add("Install beta after discovery", &["--category", "docs"])
        .await;
    project
        .assert_ineligible(
            &task,
            "beta",
            "unavailable",
            "scripted executable unavailable",
        )
        .await;
    missing.store(false, Ordering::SeqCst);
    project.wait_for_open(&task, "beta").await;
    project.stop(service).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_clears_missing_executable_cooldown() {
    let project = Project::new(ROUTED);
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    let task = project
        .add("Retry on beta after installation", &["--category", "docs"])
        .await;
    project.wait_for_open(&task, "beta").await;
    project.stop(service).await;
    project.opened.lock().unwrap().clear();

    let missing = &project.discovery.beta_executable_missing;
    missing.store(true, Ordering::SeqCst);
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    project
        .assert_ineligible(
            &task,
            "beta",
            "unavailable",
            "scripted executable unavailable",
        )
        .await;
    missing.store(false, Ordering::SeqCst);
    project.json(&["task", "retry", &task, "--json"]).await;
    project.wait_for_open(&task, "beta").await;
    project.stop(service).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discovery_completion_rechecks_cancellation_and_capacity() {
    let mut project = Project::new(ROUTED);
    let release = Arc::new(Semaphore::new(0));
    let discovery = Arc::get_mut(&mut project.discovery).unwrap();
    discovery.hang_model = Some("beta-model");
    discovery.release = Some(release.clone());
    let config = fs::read_to_string(&project.workflow).unwrap();
    fs::write(
        &project.workflow,
        config.replace("max_concurrent_agents: 5", "max_concurrent_agents: 1"),
    )
    .unwrap();
    let canceled = project
        .add("Cancel before discovery finishes", &["--category", "docs"])
        .await;
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    project.discovery.wait_for("beta", "beta-model").await;
    project.json(&["task", "cancel", &canceled, "--json"]).await;
    let active = project.add("Fill global capacity", &[]).await;
    project.wait_for_open(&active, "alpha").await;
    let waiting = project
        .add("Wait for global capacity", &["--category", "docs"])
        .await;
    release.close();
    timeout(Duration::from_secs(2), async {
        while project.discovery.dropped.load(Ordering::SeqCst) == 0 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("discovery did not complete");
    project
        .assert_ineligible(&waiting, "beta", "at_capacity", "global concurrency")
        .await;
    assert_eq!(
        project.json(&["task", "show", &canceled, "--json"]).await["journal_state"],
        "Canceled"
    );
    project.json(&["task", "cancel", &active, "--json"]).await;
    project.wait_for_open(&waiting, "beta").await;
    assert_eq!(project.opened.lock().unwrap().len(), 2);
    project.stop(service).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reload_authorization_only_discovers_affected_provider_without_holding_scheduler() {
    let mut project = Project::new(ROUTED);
    Arc::get_mut(&mut project.discovery).unwrap().hang_model = Some("new-beta");
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    let warmup = project.add("Warm up service", &[]).await;
    project.wait_for_open(&warmup, "alpha").await;
    let active_digest = project.json(&["status", "--json"]).await["workflow_digest"].clone();
    let original_calls = project.discovery.count("alpha", "alpha-model");
    let workflow = fs::read_to_string(&project.workflow)
        .unwrap()
        .replace("model: beta-model", "model: new-beta");
    fs::write(&project.workflow, workflow).unwrap();
    project.discovery.wait_for("beta", "new-beta").await;
    assert_eq!(
        project.discovery.count("alpha", "alpha-model"),
        original_calls,
        "reload discovered an unchanged provider"
    );
    let status = timeout(Duration::from_secs(2), project.json(&["status", "--json"]))
        .await
        .expect("status waited for reload discovery");
    assert_eq!(status["workflow_digest"], active_digest);
    assert!(
        status["pending_reload_authorization"]
            .as_str()
            .unwrap()
            .contains("providers.beta.model")
    );
    let ready = project.add("Dispatch during reload", &[]).await;
    project.wait_for_open(&ready, "alpha").await;
    project.stop(service).await;
    assert_eq!(project.discovery.dropped.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn reload_revokes_a_route_when_the_pinned_model_changes() {
    let project = Project::new(ROUTED);
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    let task = project.add("Pinned while running", &[]).await;
    project.wait_for_open(&task, "alpha").await;

    let workflow = fs::read_to_string(&project.workflow)
        .unwrap()
        .replace("model: alpha-model", "model: changed-model");
    fs::write(&project.workflow, workflow).unwrap();
    project
        .assert_ineligible(&task, "alpha", "unauthorized", "pinned model")
        .await;
    assert_eq!(project.opened.lock().unwrap().len(), 1);
    project.stop(service).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cooldown_applies_only_to_the_selected_provider() {
    let project = Project::new(ROUTED);
    let service = project.start(&[("alpha", false), ("beta", false)]).await;
    let journal = symphony_core::Journal::new(
        symphony_core::ProjectDb::open(&project.paths.db_path).unwrap(),
    )
    .unwrap();
    let now = chrono::Utc::now();
    journal
        .set_provider_status(
            "beta",
            symphony_core::ProviderHealth::RateLimited,
            Some("fixture cooldown".to_owned()),
            Some(now + chrono::Duration::minutes(1)),
            now,
        )
        .await
        .unwrap();
    let task = project.add("Cooling down", &["--category", "docs"]).await;
    project
        .assert_ineligible(&task, "beta", "rate_limited", "fixture cooldown")
        .await;
    let ready = project.add("Other provider", &[]).await;
    project.wait_for_open(&ready, "alpha").await;
    project.stop(service).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn legacy_codex_workflow_uses_the_implicit_route() {
    let project = Project::new(
        "codex:\n  model: gpt-6.2-sol\n  effort: high\n  profile: symphony-worktree\n",
    );
    let task = project.add("Legacy task", &["--mode", "auto"]).await;
    // Simulate the last schema before routes without modifying any legacy data.
    symphony_core::ProjectDb::open(&project.paths.db_path)
        .unwrap()
        .interact_blocking::<_, (), symphony_core::DbError>(|conn| {
            conn.execute_batch(
                "ALTER TABLE local_tasks DROP COLUMN category;
                 ALTER TABLE local_tasks DROP COLUMN provider;
                 DROP TABLE journal_route_statuses;
                 ALTER TABLE journal_tasks DROP COLUMN pinned_route_json;
                 ALTER TABLE journal_generations DROP COLUMN pinned_route_json;
                 UPDATE schema_versions SET version = 1 WHERE component = 'local_tracker';
                 UPDATE schema_versions SET version = 3 WHERE component = 'journal';",
            )?;
            Ok(())
        })
        .unwrap();
    let offline = project.json(&["task", "show", &task, "--json"]).await;
    assert_eq!(offline["task"]["identifier"], task);
    assert_eq!(offline["journal"]["effective_mode"], "auto");
    let service = project.start(&[("codex", false)]).await;
    project.wait_for_open(&task, "codex").await;
    let view = project.json(&["task", "show", &task, "--json"]).await;
    assert_eq!(
        view["route"]["matched_rule"]["rule"],
        "legacy_codex_default"
    );
    project.stop(service).await;
}

#[tokio::test]
async fn offline_status_resolves_workflow_from_project_root() {
    let mut project = Project::new(
        "providers:\n  claude:\n    command: [claude]\n    account_class: subscription\n    model: sonnet\n    authorized: true\nrouting:\n  default_provider: claude\n",
    );
    symphony_core::Workflow::load(&project.workflow).unwrap();
    project.repo = project.repo.join("nested");
    fs::create_dir(&project.repo).unwrap();
    let status = project.json(&["status", "--json"]).await;
    assert_eq!(
        status["provider_security"]["claude"]["branch_protection"]["level"],
        "enforced"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_routes_all_providers_and_approval_wait_releases_worker_slot() {
    let project = Project::with_slots(
        "providers:
  codex:
    model: gpt-6.2-sol
    effort: high
    profile: symphony-worktree
    authorized: true
  claude:
    command: [claude]
    account_class: subscription
    model: sonnet
    authorized: true
  antigravity-acp:
    command: [agy, acp]
    account_class: oauth
    model: gemini-4-neon
    authorized: true
  opencode:
    command: [opencode, acp]
    account_class: free
    model: opencode/deepseek-v4.1-flash-free
    authorized: true
routing:
  default_provider: codex
",
        1,
    );
    let providers = [
        ("codex", false),
        ("claude", false),
        ("antigravity-acp", false),
        ("opencode", false),
    ];
    let report = project.json(&["preflight", "--json"]).await;
    let entries = report["providers"].as_array().unwrap();
    assert_eq!(entries.len(), providers.len());
    for provider in entries {
        assert_eq!(provider["authorized"], true);
        assert_eq!(provider["registered"], true);
        assert_eq!(
            provider["security"]["controller_branch_actions"]["level"],
            "enforced"
        );
        let branch_level = match provider["provider"].as_str().unwrap() {
            "codex" | "claude" => "enforced",
            _ => "advisory",
        };
        assert_eq!(
            provider["security"]["branch_protection"]["level"],
            branch_level
        );
        assert_eq!(provider["security"]["network"]["level"], "advisory");
        assert_eq!(
            provider["security"]["destructive_commands"]["level"],
            "advisory"
        );
        assert!(
            !provider["security"]["limitations"]
                .as_str()
                .unwrap()
                .is_empty()
        );
    }
    let service = project.start(&providers).await;
    let first = project
        .add("Require approval", &["--provider", "claude"])
        .await;
    let awaiting = project
        .wait_for_journal_state(&first, "AwaitingHuman")
        .await;
    let request = &awaiting["journal"]["pending_request"];
    assert_eq!(request["kind"], "approval");
    assert_eq!(request["status"], "pending");
    assert_eq!(awaiting["journal"]["effective_mode"], "auto");
    let worktree = Path::new(awaiting["journal"]["worktree_path"].as_str().unwrap());
    assert!(git(worktree, &["symbolic-ref", "--short", "HEAD"]).starts_with("symphony/"));

    for provider in ["antigravity-acp", "opencode", "codex"] {
        let second = project.add("Other task", &["--provider", provider]).await;
        project.wait_for_open(&second, provider).await;
        project.wait_for_journal_state(&second, "Running").await;
        assert_eq!(
            project.json(&["task", "show", &first, "--json"]).await["journal"]["pending_request"],
            *request,
        );
        project.json(&["task", "cancel", &second, "--json"]).await;
    }
    project.stop(service).await;
    let offline = project.json(&["status", "--json"]).await;
    assert_eq!(
        offline["provider_security"]["opencode"]["workspace"]["level"],
        "advisory"
    );

    let service = project.start(&providers).await;
    assert_eq!(
        project.json(&["task", "show", &first, "--json"]).await["journal"]["pending_request"],
        *request,
    );
    let rev = request["bound_journal_revision"]
        .as_u64()
        .unwrap()
        .to_string();
    project
        .json(&[
            "task",
            "approve",
            &first,
            "--request-id",
            request["request_id"].as_str().unwrap(),
            "--revision",
            &rev,
            "--json",
        ])
        .await;
    timeout(Duration::from_secs(8), async {
        while project
            .opened
            .lock()
            .unwrap()
            .iter()
            .filter(|(id, _)| id == &first)
            .count()
            < 2
        {
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("operator grant resumed task");
    let live = project.json(&["status", "--json"]).await;
    assert_eq!(
        live["provider_security"].as_object().unwrap().len(),
        providers.len()
    );
    assert_eq!(
        project.json(&["task", "show", &first, "--json"]).await["journal_state"],
        "Running"
    );
    project.stop(service).await;
}
