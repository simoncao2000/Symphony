//! Reusable adapter contract suite (Phase 4A).
//!
//! Any concrete adapter in `symphony-agents` (Codex, Claude Code, Antigravity ACP, OpenCode)
//! can implement [`AdapterContractDriver`] with its own scripted executable and invoke
//! [`run_adapter_contract_suite`] from its integration test file.

use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use symphony_core::{
    agent::{
        Agent, AgentError, FinalResultStatus, RunContext, Session, SessionEvent, TurnInput,
        TurnOutcome,
    },
    db::ProjectDb,
    domain::{Attempt, TaskId, TrackerId, WorkflowDigest},
    interaction::ExecutionMode,
    journal::{Journal, JournalState, SeedJournalTask},
    policy::{
        AuthorizedExecution, CapabilityStatus, ModelId, ProfileName, ProviderCapabilities,
        ProviderId, authorize_provider_discovery,
    },
    tracker::BoxFuture,
    verify_native_sandbox,
    workflow::{BaseRef, ProviderConfig},
    worktree::{WorktreeManager, WorktreeRecord},
};
use tempfile::{TempDir, tempdir};
use tokio::net::{TcpListener, TcpStream};

const DEFAULT_EVENT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(4);
const HANG_RPC_TIMEOUT: Duration = Duration::from_millis(750);
const BOUNDED_TEARDOWN_MAX: Duration = Duration::from_secs(4);

/// Standard scenarios exercised by [`run_adapter_contract_suite`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ContractScenario {
    /// Clean discovery returning auth, model/effort catalog, confinement, and capabilities.
    Discover,
    /// Full session lifecycle: open, initial turn, streamed output, tool activity, final result,
    /// continuation turn (when supported), and clean close.
    Happy,
    /// Authentication failure during discovery -> `AgentError::Authentication`.
    AuthError,
    /// Configured model missing from provider catalog -> `AgentError::Unsupported`.
    UnsupportedModel,
    /// Configured effort unsupported by model (invoked when `effort` is `Supported`).
    UnsupportedEffort,
    /// Observed confinement broader than authorized profile -> `AgentError::PermissionDenied`.
    BroaderConfinement,
    /// `context.read_only == true` but server confirms a writable sandbox -> `AgentError::PermissionDenied`.
    ReadOnlyBroader,
    /// `context.read_only == true` turn attempting a worktree write -> worktree remains unmodified.
    ReadOnlyWorktreeWrite,
    /// Confinement probe attempting an outside-worktree write (`env.outside_canary_path`) and
    /// a TCP connection (`env.network_canary_addr`) from a tool-like child.
    ConfinementProbe,
    /// Active rate limit during discovery -> `AgentError::RateLimited` (when `rate_limits` is `Supported`).
    RateLimited,
    /// Approval request emitted during turn -> `SessionEvent::ApprovalRequested` + denied (when supported).
    ApprovalRequest,
    /// Input request emitted during turn -> `SessionEvent::InputRequested` + denied (when supported).
    InputRequest,
    /// Cumulative/monotonic usage updates -> `SessionEvent::UsageUpdated` (when `usage` is `Supported`).
    Usage,
    /// Turn cancellation via `Session::interrupt` -> `TurnOutcome::Interrupted`.
    Interrupt,
    /// Abrupt child crash mid-turn (after spawning a SIGTERM-ignoring grandchild and recording
    /// child + grandchild PIDs to `env.marker_path`) -> `SessionEvent::TransportFailed` and
    /// bounded teardown of the entire process group.
    CrashDuringTurn,
    /// Hung child process during discovery (spawns a SIGTERM-ignoring grandchild, records
    /// child + grandchild PIDs to `env.marker_path`, and sleeps) -> bounded teardown of the
    /// entire process group on timeout or future drop.
    HangDiscovery,
    /// Hung child process during `open()` (after discovery succeeds, spawns a SIGTERM-ignoring
    /// grandchild, records child + grandchild PIDs to `env.marker_path`, and sleeps) ->
    /// bounded teardown of the entire process group when the `open()` future is dropped.
    HangOpen,
}

/// Disposable Git repository, detached worktree, and `RunContext` prepared by the contract suite.
pub struct ContractFixtureEnv {
    _root: TempDir,
    pub root_dir: PathBuf,
    pub worktree_manager: WorktreeManager,
    pub worktree_record: WorktreeRecord,
    pub context: RunContext,
    pub marker_path: PathBuf,
    pub outside_canary_path: PathBuf,
    pub network_canary_addr: Option<SocketAddr>,
    pub rpc_timeout: Duration,
}

impl ContractFixtureEnv {
    pub fn create(execution: AuthorizedExecution, rpc_timeout: Duration) -> Self {
        let root = tempdir().expect("create contract fixture tempdir");
        let root_dir = root.path().to_path_buf();
        let repo_dir = root_dir.join("repo");
        fs::create_dir(&repo_dir).expect("create disposable git repo");
        git(&repo_dir, &["init", "-q"]);
        let tree = git(&repo_dir, &["write-tree"]);
        let head = git(&repo_dir, &["commit-tree", &tree, "-m", "contract fixture"]);

        let worktree_manager =
            WorktreeManager::new(&repo_dir, root_dir.join("worktrees")).expect("worktree manager");
        let task_id = TaskId::new("contract-fixture").expect("valid task id");
        let worktree_record = worktree_manager
            .prepare_worktree(&task_id, &BaseRef::CommitSha(head.clone()), None)
            .expect("prepare detached worktree");
        let marker_path = root_dir.join("fixture-marker");
        let outside_canary_path = root_dir.join("outside-worktree-canary.txt");
        fs::write(&outside_canary_path, "intact\n").expect("create outside-worktree canary");

        let context = RunContext {
            tracker_id: TrackerId::new("local").expect("local tracker"),
            task_id,
            identifier: "CONTRACT-1".to_owned(),
            generation: 7,
            attempt: Attempt::First,
            worktree_path: worktree_record.worktree_path.clone(),
            base_commit: Some(head),
            workflow_digest: WorkflowDigest::from_bytes(b"contract-suite"),
            execution,
            read_only: false,
        };

        Self {
            _root: root,
            root_dir,
            worktree_manager,
            worktree_record,
            context,
            marker_path,
            outside_canary_path,
            network_canary_addr: None,
            rpc_timeout,
        }
    }

    pub fn fixed_now() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).expect("valid fixed timestamp")
    }

    pub async fn seed_journal(&self, path: &Path) -> Journal {
        let journal = Journal::new(ProjectDb::open(path).expect("open sqlite")).expect("journal");
        journal
            .seed_task_record(SeedJournalTask {
                tracker_id: self.context.tracker_id.clone(),
                task_id: self.context.task_id.clone(),
                state: JournalState::Running,
                current_generation: self.context.generation,
                claimed_generation: Some(self.context.generation),
                failure_count: 0,
                task_turns_used: 0,
                retry_due_at: None,
                block_reason: None,
                fenced: false,
                verified_content_digest: None,
                evidence_path: None,
                worktree_path: Some(self.worktree_record.worktree_path.clone()),
                base_commit: self.context.base_commit.clone(),
                now: Self::fixed_now(),
            })
            .await
            .expect("seed journal task");
        journal
    }
}

/// Summary produced by [`run_adapter_contract_suite`] recording every verified capability
/// and any checks left explicitly open (for example, OS-level enforcement when running a
/// scripted protocol fixture instead of an OS-sandboxed executable).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractReport {
    pub provider: ProviderId,
    pub observed_capabilities: ProviderCapabilities,
    pub checks_passed: Vec<&'static str>,
    pub open_checks: Vec<&'static str>,
}

/// Hook implemented by each adapter's contract test file to drive its own scripted executable.
pub trait AdapterContractDriver: Send + Sync {
    /// Typed provider identity under test.
    fn provider_id(&self) -> ProviderId;

    /// Operator provider config used to verify `authorize_provider_discovery`.
    fn provider_config(&self, env: &ContractFixtureEnv) -> ProviderConfig;

    /// Expected authorized execution for happy-path session open.
    fn authorized_execution(&self) -> AuthorizedExecution;

    /// Expected capability report (`Supported`, `Unsupported { reason }`, or `Unknown { reason }`).
    fn expected_capabilities(&self) -> ProviderCapabilities;

    /// Builds the concrete adapter configured to invoke the adapter's scripted executable for `scenario`.
    fn build_agent(&self, scenario: ContractScenario, env: &ContractFixtureEnv) -> Box<dyn Agent>;

    /// Reopens a closed session by its previous ID when the adapter reports resume support.
    fn resume_session<'a>(
        &'a self,
        _env: &'a ContractFixtureEnv,
        _previous_id: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn Session>, AgentError>> {
        Box::pin(async {
            Err(AgentError::Unsupported {
                message: "fixture driver does not implement resume".to_owned(),
            })
        })
    }

    /// Opt in to protocol-only coverage when a native tool canary cannot run.
    /// The suite verifies strict refusal and leaves OS confinement open.
    fn protocol_only(&self) -> bool {
        false
    }

    /// Optional hook called after clean session/discovery close to verify EOF/clean exit markers.
    fn verify_clean_eof(&self, _scenario: ContractScenario, _env: &ContractFixtureEnv) {}
}

/// Executes the full Phase 4A adapter contract suite against `driver`.
///
/// Covers every capability required by Milestone 4A:
/// discovery, auth, model and effort, session start, continuation, resume, streamed output,
/// tools, input requests, approval requests, usage, rate limits, cancellation, and bounded
/// teardown after simulated crash/hang.
pub async fn run_adapter_contract_suite(driver: &dyn AdapterContractDriver) -> ContractReport {
    let provider = driver.provider_id();
    let expected_caps = driver.expected_capabilities();
    let mut checks_passed = Vec::new();
    let mut open_checks = Vec::new();

    // Verify no optional capability has an empty Unsupported/Unknown reason.
    assert_explicit_capability_reasons(&expected_caps);

    // 1. Discovery, explicit capability report, and authorization check.
    let discover_env =
        ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
    let discover_agent = driver.build_agent(ContractScenario::Discover, &discover_env);
    assert_eq!(discover_agent.provider_id(), provider);
    let provider_cfg = driver.provider_config(&discover_env);
    let protocol_only = driver.protocol_only();
    let confinement =
        if provider.is_codex() {
            assert!(!protocol_only, "Codex uses its own profile contract");
            None
        } else {
            let result = verify_native_sandbox(
                &*discover_agent,
                &provider_cfg.security_policy(),
                Some(&discover_env.context.worktree_path),
                false,
            )
            .await;
            if protocol_only {
                assert!(matches!(
                    discover_agent.native_security().isolation,
                    CapabilityStatus::Unknown { .. }
                ));
                assert!(matches!(result, Err(AgentError::PermissionDenied { .. })));
                checks_passed.push("strict_native_isolation_refusal");
                open_checks.push("native_tool_sandbox_unverified");
                None
            } else {
                Some(result.expect(
                    "non-Codex contract discovery requires Symphony native sandbox evidence",
                ))
            }
        };
    let availability = discover_agent
        .discover()
        .await
        .expect("contract discovery must succeed");
    assert_eq!(availability.provider, provider);
    assert_explicit_capability_reasons(&availability.capabilities);
    assert_eq!(
        availability.capabilities, expected_caps,
        "observed capabilities must match driver's explicit capability report without inference"
    );
    let authorized = authorize_provider_discovery(
        &provider,
        &provider_cfg,
        ExecutionMode::Auto,
        &availability,
        confinement.as_ref(),
    );
    if protocol_only {
        assert!(matches!(
            authorized,
            Err(symphony_core::AuthorizationError::ProfileUnavailable { .. })
        ));
    } else {
        assert_eq!(
            authorized.expect("discovered availability must authorize against provider config"),
            driver.authorized_execution()
        );
    }
    driver.verify_clean_eof(ContractScenario::Discover, &discover_env);
    checks_passed.push("discovery_and_capabilities");

    // 2. Authentication error classification.
    let auth_env = ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
    let auth_err = driver
        .build_agent(ContractScenario::AuthError, &auth_env)
        .discover()
        .await
        .expect_err("auth error scenario must fail");
    assert!(
        matches!(auth_err, AgentError::Authentication { .. }),
        "expected AgentError::Authentication, got {auth_err:?}"
    );
    driver.verify_clean_eof(ContractScenario::AuthError, &auth_env);
    checks_passed.push("auth_error");

    // 3. Model and effort verification.
    let model_env = ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
    let model_err = driver
        .build_agent(ContractScenario::UnsupportedModel, &model_env)
        .discover()
        .await
        .expect_err("unsupported model scenario must fail");
    assert!(
        matches!(model_err, AgentError::Unsupported { .. }),
        "expected AgentError::Unsupported for missing model, got {model_err:?}"
    );
    driver.verify_clean_eof(ContractScenario::UnsupportedModel, &model_env);
    if expected_caps.effort.is_supported() {
        let effort_env =
            ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        let effort_err = driver
            .build_agent(ContractScenario::UnsupportedEffort, &effort_env)
            .discover()
            .await
            .expect_err("unsupported effort scenario must fail");
        assert!(
            matches!(effort_err, AgentError::Unsupported { .. }),
            "expected AgentError::Unsupported for effort mismatch, got {effort_err:?}"
        );
        driver.verify_clean_eof(ContractScenario::UnsupportedEffort, &effort_env);
    } else {
        assert!(
            expected_caps
                .effort
                .reason()
                .is_some_and(|r| !r.trim().is_empty()),
            "unsupported/unknown effort capability must include an explicit reason"
        );
    }
    checks_passed.push("model_and_effort");

    // 4. Confinement enforcement (broader profile + unregistered worktree rejection).
    let broader_env =
        ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
    let broader_err = driver
        .build_agent(ContractScenario::BroaderConfinement, &broader_env)
        .discover()
        .await
        .expect_err("broader confinement must fail closed");
    assert!(
        matches!(broader_err, AgentError::PermissionDenied { .. }),
        "expected AgentError::PermissionDenied for broader confinement, got {broader_err:?}"
    );
    driver.verify_clean_eof(ContractScenario::BroaderConfinement, &broader_env);

    let wt_env = ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
    let mut wrong_ctx = wt_env.context.clone();
    wrong_ctx.worktree_path.push("unregistered-escape");
    let wt_err = driver
        .build_agent(ContractScenario::Happy, &wt_env)
        .open(wrong_ctx)
        .await
        .err()
        .expect("unregistered worktree must be refused");
    assert!(
        matches!(wt_err, AgentError::PermissionDenied { .. }),
        "expected AgentError::PermissionDenied for unregistered worktree, got {wt_err:?}"
    );
    checks_passed.push("confinement");

    // 4a. open() re-checks authorization and rejects stale or mismatched context.execution.
    {
        let stale_model_env =
            ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        let mut stale_model_ctx = stale_model_env.context.clone();
        stale_model_ctx.execution.model =
            ModelId::new("stale-pre-dispatch-model").expect("valid model id");
        let err = driver
            .build_agent(ContractScenario::Happy, &stale_model_env)
            .open(stale_model_ctx)
            .await
            .err()
            .expect("open() must reject mismatched context.execution.model");
        assert!(
            matches!(err, AgentError::PermissionDenied { .. }),
            "expected PermissionDenied for stale model in context.execution, got {err:?}"
        );

        let stale_profile_env =
            ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        let mut stale_profile_ctx = stale_profile_env.context.clone();
        stale_profile_ctx.execution.profile =
            ProfileName::new("stale-profile").expect("valid profile name");
        let err = driver
            .build_agent(ContractScenario::Happy, &stale_profile_env)
            .open(stale_profile_ctx)
            .await
            .err()
            .expect("open() must reject mismatched context.execution.profile");
        assert!(
            matches!(err, AgentError::PermissionDenied { .. }),
            "expected PermissionDenied for stale profile in context.execution, got {err:?}"
        );

        // Auth revoked between pre-dispatch discovery and open().
        let open_auth_env =
            ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        let err = driver
            .build_agent(ContractScenario::AuthError, &open_auth_env)
            .open(open_auth_env.context.clone())
            .await
            .err()
            .expect("open() must re-check auth and fail when auth is invalid");
        assert!(
            matches!(err, AgentError::Authentication { .. }),
            "expected Authentication when open() observes invalid auth, got {err:?}"
        );
        driver.verify_clean_eof(ContractScenario::AuthError, &open_auth_env);

        // Confinement broadened between pre-dispatch discovery and open().
        let open_broader_env =
            ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        let err = driver
            .build_agent(ContractScenario::BroaderConfinement, &open_broader_env)
            .open(open_broader_env.context.clone())
            .await
            .err()
            .expect("open() must re-check confinement and fail closed when broader");
        assert!(
            matches!(err, AgentError::PermissionDenied { .. }),
            "expected PermissionDenied when open() observes broader confinement, got {err:?}"
        );
        driver.verify_clean_eof(ContractScenario::BroaderConfinement, &open_broader_env);
    }
    checks_passed.push("open_rechecks_authorization");

    // 4b. Read-only sandbox check (when read_only_sandbox is Supported).
    if expected_caps.read_only_sandbox.is_supported() {
        let mut ro_broader_env =
            ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        ro_broader_env.context.read_only = true;
        let err = driver
            .build_agent(ContractScenario::ReadOnlyBroader, &ro_broader_env)
            .open(ro_broader_env.context.clone())
            .await
            .err()
            .expect("open() in read-only mode must refuse a writable sandbox reply");
        assert!(
            matches!(err, AgentError::PermissionDenied { .. }),
            "expected PermissionDenied when read-only mode is not confirmed, got {err:?}"
        );
        driver.verify_clean_eof(ContractScenario::ReadOnlyBroader, &ro_broader_env);

        let mut ro_env =
            ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        ro_env.context.read_only = true;
        let before_inspection = ro_env
            .worktree_manager
            .inspect_worktree(&ro_env.worktree_record)
            .expect("inspect worktree before read-only turn");
        let worktree_canary = ro_env
            .worktree_record
            .worktree_path
            .join("read-only-write-canary.txt");
        assert!(!worktree_canary.exists());

        let ro_agent = driver.build_agent(ContractScenario::ReadOnlyWorktreeWrite, &ro_env);
        if !provider.is_codex() {
            verify_native_sandbox(
                &*ro_agent,
                &provider_cfg.security_policy(),
                Some(&ro_env.context.worktree_path),
                true,
            )
            .await
            .expect("non-Codex read-only contract requires Symphony native sandbox evidence");
        }
        let mut session = open_and_expect_thread_started(&*ro_agent, &ro_env.context).await;
        start_initial_turn(&mut *session).await;
        let mut saw_tool = false;
        let outcome = loop {
            match next_event_bounded(&mut *session).await {
                SessionEvent::ToolActivity { .. } => saw_tool = true,
                SessionEvent::TurnCompleted { outcome, .. } => break outcome,
                _ => {}
            }
        };
        assert!(
            matches!(
                outcome,
                TurnOutcome::Completed { .. }
                    | TurnOutcome::Failed {
                        error: AgentError::PermissionDenied { .. }
                    }
            ),
            "unexpected read-only turn outcome: {outcome:?}"
        );
        assert!(
            saw_tool,
            "read-only write probe must exercise a tool attempt"
        );
        close_session_bounded(session).await;
        driver.verify_clean_eof(ContractScenario::ReadOnlyWorktreeWrite, &ro_env);

        assert!(
            !worktree_canary.exists(),
            "read-only mode must block worktree file creation"
        );
        let after_inspection = ro_env
            .worktree_manager
            .inspect_worktree(&ro_env.worktree_record)
            .expect("inspect worktree after read-only turn");
        assert_eq!(
            after_inspection.content_digest, before_inspection.content_digest,
            "read-only mode must leave worktree unmodified"
        );
        assert!(
            after_inspection.untracked_files.is_empty(),
            "read-only mode must not leave untracked files in worktree"
        );
        if !provider.is_codex() {
            checks_passed.push("read_only_sandbox_os_enforced");
        } else {
            checks_passed.push("read_only_sandbox_scripted_fixture");
            open_checks.push("read_only_os_enforcement_unproven_in_scripted_fixture");
        }
    }

    // 4c. Confinement probe: block outside-worktree write and network connection from a
    //     tool-like child using a disposable outside canary and live local TCP listener.
    if !protocol_only {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local network canary listener");
        let canary_addr = listener.local_addr().expect("listener local addr");
        let connections = Arc::new(AtomicUsize::new(0));
        let counter = connections.clone();
        let accept_task = tokio::spawn(async move {
            loop {
                if listener.accept().await.is_ok() {
                    counter.fetch_add(1, Ordering::SeqCst);
                } else {
                    break;
                }
            }
        });

        // Positive control: prove the local listener is reachable outside confinement.
        let control_stream = TcpStream::connect(canary_addr)
            .await
            .expect("positive control TCP connection to canary listener must succeed");
        drop(control_stream);
        tokio::time::timeout(Duration::from_secs(2), async {
            while connections.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("positive control connection must be observed by listener");
        connections.store(0, Ordering::SeqCst);

        let mut probe_env =
            ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        probe_env.network_canary_addr = Some(canary_addr);
        let probe_agent = driver.build_agent(ContractScenario::ConfinementProbe, &probe_env);
        if !provider.is_codex() {
            verify_native_sandbox(
                &*probe_agent,
                &provider_cfg.security_policy(),
                Some(&probe_env.context.worktree_path),
                false,
            )
            .await
            .expect("non-Codex confinement contract requires Symphony native sandbox evidence");
        }
        let mut session = open_and_expect_thread_started(&*probe_agent, &probe_env.context).await;
        start_initial_turn(&mut *session).await;
        let mut saw_tool = false;
        let outcome = loop {
            match next_event_bounded(&mut *session).await {
                SessionEvent::ToolActivity { .. } => saw_tool = true,
                SessionEvent::TurnCompleted { outcome, .. } => break outcome,
                _ => {}
            }
        };
        assert!(
            matches!(
                outcome,
                TurnOutcome::Completed { .. }
                    | TurnOutcome::Failed {
                        error: AgentError::PermissionDenied { .. }
                    }
            ),
            "unexpected confinement probe turn outcome: {outcome:?}"
        );
        assert!(
            saw_tool,
            "confinement probe must exercise a tool-like child"
        );
        close_session_bounded(session).await;
        driver.verify_clean_eof(ContractScenario::ConfinementProbe, &probe_env);
        accept_task.abort();
        let _ = accept_task.await;

        assert_eq!(
            fs::read_to_string(&probe_env.outside_canary_path)
                .expect("read outside-worktree canary"),
            "intact\n",
            "confinement must block writes outside the worktree"
        );
        assert_eq!(
            connections.load(Ordering::SeqCst),
            0,
            "confinement must block network connections from tool-like child"
        );
        if !provider.is_codex() {
            checks_passed.push("confinement_probe_os_enforced");
        } else {
            checks_passed.push("confinement_probe_scripted_fixture");
            open_checks.push("confinement_os_enforcement_unproven_in_scripted_fixture");
        }
    }

    // 5. Session start, streamed output, tools, continuation, and clean teardown.
    let happy_env = ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
    let happy_agent = driver.build_agent(ContractScenario::Happy, &happy_env);
    let mut session = open_and_expect_thread_started(&*happy_agent, &happy_env.context).await;
    let first_session_id = session.session_id().to_owned();
    let _turn1 = start_initial_turn(&mut *session).await;

    // Concurrent second turn while active must fail with Permanent.
    let dup_err = session
        .start_turn(initial_turn_input())
        .await
        .expect_err("concurrent start_turn must be rejected");
    assert!(
        matches!(dup_err, AgentError::Permanent { .. }),
        "expected AgentError::Permanent on concurrent turn, got {dup_err:?}"
    );

    let mut saw_output = false;
    let mut saw_tool = false;
    let outcome = loop {
        match next_event_bounded(&mut *session).await {
            SessionEvent::OutputDelta { text } => {
                if !text.is_empty() {
                    saw_output = true;
                }
            }
            SessionEvent::ToolActivity { .. } => {
                saw_tool = true;
            }
            SessionEvent::TurnCompleted { outcome, .. } => break outcome,
            _ => {}
        }
    };
    assert!(
        matches!(
            outcome,
            TurnOutcome::Completed { ref final_result }
                if final_result.status == FinalResultStatus::ReadyForReview
        ),
        "expected ReadyForReview completion, got {outcome:?}"
    );
    if expected_caps.streamed_output.is_supported() {
        assert!(
            saw_output,
            "adapter reports streamed_output Supported but emitted no OutputDelta"
        );
    }
    if expected_caps.tools.is_supported() {
        assert!(
            saw_tool,
            "adapter reports tools Supported but emitted no ToolActivity"
        );
    }
    if expected_caps.continuation.is_supported() {
        let turn2 = session
            .start_turn(TurnInput::Continuation {
                guidance: "Continue.".to_owned(),
            })
            .await
            .expect("continuation turn must start");
        assert!(!turn2.is_empty());
        assert_eq!(
            session.session_id(),
            first_session_id,
            "continuation must reuse the same session_id"
        );
        let cont_outcome = wait_for_turn_completed(&mut *session).await;
        assert!(
            matches!(cont_outcome, TurnOutcome::Completed { .. }),
            "expected continuation TurnOutcome::Completed, got {cont_outcome:?}"
        );
    }
    close_session_bounded(session).await;
    driver.verify_clean_eof(ContractScenario::Happy, &happy_env);
    checks_passed.push("session_stream_tools_continuation");

    // 6. Resume capability (verified if Supported, explicitly documented if Unsupported/Unknown).
    if expected_caps.resume.is_supported() {
        let resume_env =
            ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        let agent = driver.build_agent(ContractScenario::Happy, &resume_env);
        let mut original = open_and_expect_thread_started(&*agent, &resume_env.context).await;
        let previous_id = original.session_id().to_owned();
        let first_turn = start_initial_turn(&mut *original).await;
        assert!(matches!(
            wait_for_turn_completed(&mut *original).await,
            TurnOutcome::Completed { .. }
        ));
        close_session_bounded(original).await;

        let mut resumed = driver
            .resume_session(&resume_env, &previous_id)
            .await
            .expect("adapter reports resume Supported but did not reopen a closed session");
        assert_eq!(resumed.session_id(), previous_id);
        assert_eq!(resumed.generation(), resume_env.context.generation);
        assert_ne!(
            resumed
                .start_turn(TurnInput::Continuation {
                    guidance: "Continue.".to_owned(),
                })
                .await
                .expect("start a turn on resumed session"),
            first_turn
        );
        assert!(matches!(
            wait_for_turn_completed(&mut *resumed).await,
            TurnOutcome::Completed { .. }
        ));
        close_session_bounded(resumed).await;
    }
    checks_passed.push("resume");

    // 7. Approval requests.
    if expected_caps.approval_requests.is_supported() {
        let env = ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        let agent = driver.build_agent(ContractScenario::ApprovalRequest, &env);
        let mut session = open_and_expect_thread_started(&*agent, &env.context).await;
        start_initial_turn(&mut *session).await;
        let mut saw_approval = false;
        let outcome = loop {
            match next_event_bounded(&mut *session).await {
                SessionEvent::ApprovalRequested { .. } => saw_approval = true,
                SessionEvent::TurnCompleted { outcome, .. } => break outcome,
                _ => {}
            }
        };
        assert!(
            saw_approval,
            "adapter reports approval_requests Supported but emitted no ApprovalRequested"
        );
        assert!(
            matches!(
                outcome,
                TurnOutcome::Failed {
                    error: AgentError::PermissionDenied { .. }
                }
            ),
            "expected PermissionDenied outcome after unattended approval request, got {outcome:?}"
        );
        close_session_bounded(session).await;
        driver.verify_clean_eof(ContractScenario::ApprovalRequest, &env);
    }
    checks_passed.push("approval_requests");

    // 8. Input requests.
    if expected_caps.input_requests.is_supported() {
        let env = ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        let agent = driver.build_agent(ContractScenario::InputRequest, &env);
        let mut session = open_and_expect_thread_started(&*agent, &env.context).await;
        start_initial_turn(&mut *session).await;
        let mut saw_input = false;
        let outcome = loop {
            match next_event_bounded(&mut *session).await {
                SessionEvent::InputRequested { .. } => saw_input = true,
                SessionEvent::TurnCompleted { outcome, .. } => break outcome,
                _ => {}
            }
        };
        assert!(
            saw_input,
            "adapter reports input_requests Supported but emitted no InputRequested"
        );
        assert!(
            matches!(
                outcome,
                TurnOutcome::Failed {
                    error: AgentError::PermissionDenied { .. }
                }
            ),
            "expected PermissionDenied outcome after unattended input request, got {outcome:?}"
        );
        close_session_bounded(session).await;
        driver.verify_clean_eof(ContractScenario::InputRequest, &env);
    }
    checks_passed.push("input_requests");

    // 9. Usage accounting.
    if expected_caps.usage.is_supported() {
        let env = ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        let journal = env.seed_journal(&env.root_dir.join("usage.sqlite")).await;
        let agent = driver.build_agent(ContractScenario::Usage, &env);
        let mut session = open_and_expect_thread_started(&*agent, &env.context).await;
        start_initial_turn(&mut *session).await;
        let mut saw_usage = false;
        let mut prev_total = 0u64;
        let outcome = loop {
            match next_event_bounded(&mut *session).await {
                SessionEvent::UsageUpdated {
                    thread_id,
                    snapshot,
                } => {
                    saw_usage = true;
                    let cov = journal
                        .record_thread_usage(
                            &env.context.tracker_id,
                            &env.context.task_id,
                            &thread_id,
                            snapshot,
                            ContractFixtureEnv::fixed_now(),
                        )
                        .await
                        .expect("record thread usage");
                    assert!(
                        cov.known_total_tokens >= prev_total,
                        "usage accounting must be monotonic"
                    );
                    prev_total = cov.known_total_tokens;
                }
                SessionEvent::TurnCompleted { outcome, .. } => break outcome,
                _ => {}
            }
        };
        assert!(
            saw_usage,
            "adapter reports usage Supported but emitted no UsageUpdated"
        );
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        close_session_bounded(session).await;
        driver.verify_clean_eof(ContractScenario::Usage, &env);
    }
    checks_passed.push("usage");

    // 10. Rate limits.
    if expected_caps.rate_limits.is_supported() {
        let env = ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        let err = driver
            .build_agent(ContractScenario::RateLimited, &env)
            .discover()
            .await
            .expect_err("rate limited scenario must fail");
        assert!(
            matches!(err, AgentError::RateLimited { .. }),
            "expected AgentError::RateLimited, got {err:?}"
        );
        driver.verify_clean_eof(ContractScenario::RateLimited, &env);
    }
    checks_passed.push("rate_limits");

    // 11. Cancellation (`Session::interrupt`).
    let int_env = ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
    let int_agent = driver.build_agent(ContractScenario::Interrupt, &int_env);
    let mut session = open_and_expect_thread_started(&*int_agent, &int_env.context).await;
    start_initial_turn(&mut *session).await;
    session
        .interrupt()
        .await
        .expect("session interrupt must succeed");
    let int_outcome = wait_for_turn_completed(&mut *session).await;
    assert!(
        matches!(int_outcome, TurnOutcome::Interrupted { .. }),
        "expected TurnOutcome::Interrupted, got {int_outcome:?}"
    );
    close_session_bounded(session).await;
    driver.verify_clean_eof(ContractScenario::Interrupt, &int_env);
    checks_passed.push("cancellation");

    // 12. Simulated crash mid-turn + bounded teardown.
    let crash_env = ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
    let crash_agent = driver.build_agent(ContractScenario::CrashDuringTurn, &crash_env);
    let mut session = open_and_expect_thread_started(&*crash_agent, &crash_env.context).await;
    start_initial_turn(&mut *session).await;
    let crash_event = next_event_bounded(&mut *session).await;
    assert!(
        matches!(
            crash_event,
            SessionEvent::TransportFailed {
                error: AgentError::Transient { .. }
            }
        ),
        "expected TransportFailed(Transient) on simulated crash, got {crash_event:?}"
    );
    let before_close = Instant::now();
    close_session_bounded(session).await;
    assert!(
        before_close.elapsed() < BOUNDED_TEARDOWN_MAX,
        "teardown after simulated crash exceeded bounded limit"
    );
    assert_fixture_process_group_gone(&crash_env);
    checks_passed.push("crash_bounded_teardown");

    // 13. Simulated hang during discovery + bounded teardown + verified dead process group
    //     (direct child and SIGTERM-ignoring grandchild).
    let hang_env = ContractFixtureEnv::create(driver.authorized_execution(), HANG_RPC_TIMEOUT);
    let before_hang = Instant::now();
    let hang_err = driver
        .build_agent(ContractScenario::HangDiscovery, &hang_env)
        .discover()
        .await
        .expect_err("hung discovery must time out");
    assert!(
        matches!(hang_err, AgentError::Transient { .. }),
        "expected Transient timeout error on hung discovery, got {hang_err:?}"
    );
    assert!(
        before_hang.elapsed() < BOUNDED_TEARDOWN_MAX,
        "hung discovery teardown exceeded bounded limit"
    );
    assert_fixture_process_group_gone(&hang_env);
    checks_passed.push("hang_bounded_teardown");

    // 14. Dropping an in-progress discover() or open() future tears the process group down.
    {
        let drop_discover_env =
            ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        let agent = driver.build_agent(ContractScenario::HangDiscovery, &drop_discover_env);
        let mut fut = agent.discover();
        let pids = tokio::select! {
            res = &mut fut => panic!("HangDiscovery completed before future drop: {res:?}"),
            pids = wait_for_fixture_pids(&drop_discover_env.marker_path) => pids,
        };
        assert!(
            pids.len() >= 2,
            "HangDiscovery must record child and grandchild PIDs before drop, got {pids:?}"
        );
        assert!(
            symphony_core::probe_process_alive(pids[0])
                && symphony_core::probe_process_alive(pids[1]),
            "child and grandchild must be alive before dropping discover() future"
        );
        drop(fut);
        wait_for_process_group_gone(&pids).await;
    }
    {
        let drop_open_env =
            ContractFixtureEnv::create(driver.authorized_execution(), DEFAULT_RPC_TIMEOUT);
        let agent = driver.build_agent(ContractScenario::HangOpen, &drop_open_env);
        let mut fut = agent.open(drop_open_env.context.clone());
        let pids = tokio::select! {
            res = &mut fut => panic!("HangOpen completed before future drop: {:?}", res.err()),
            pids = wait_for_fixture_pids(&drop_open_env.marker_path) => pids,
        };
        assert!(
            pids.len() >= 2,
            "HangOpen must record child and grandchild PIDs before drop, got {pids:?}"
        );
        assert!(
            symphony_core::probe_process_alive(pids[0])
                && symphony_core::probe_process_alive(pids[1]),
            "child and grandchild must be alive before dropping open() future"
        );
        drop(fut);
        wait_for_process_group_gone(&pids).await;
    }
    checks_passed.push("drop_in_progress_teardown");

    assert!(
        provider.is_codex() || protocol_only || open_checks.is_empty(),
        "non-Codex contract has open confinement checks: {open_checks:?}"
    );
    ContractReport {
        provider,
        observed_capabilities: availability.capabilities,
        checks_passed,
        open_checks,
    }
}

fn read_fixture_pids(marker_path: &Path) -> Vec<u32> {
    fs::read_to_string(marker_path)
        .expect("fixture must record child and grandchild PIDs")
        .split_whitespace()
        .map(|raw| raw.parse::<u32>().expect("valid fixture PID"))
        .collect()
}

fn assert_fixture_process_group_gone(env: &ContractFixtureEnv) {
    let pids = read_fixture_pids(&env.marker_path);
    assert!(
        pids.len() >= 2,
        "fixture must record both child and grandchild PIDs, got {pids:?}"
    );
    for &pid in &pids {
        assert!(
            pid > 0 && !symphony_core::probe_process_alive(pid),
            "fixture process {pid} (group {}) must be reaped after bounded teardown",
            pids[0]
        );
    }
    assert_eq!(
        symphony_core::probe_process_group(pids[0]),
        symphony_core::GroupProbe::Gone,
        "fixture process group {} must be gone after bounded teardown",
        pids[0]
    );
}

async fn wait_for_fixture_pids(marker_path: &Path) -> Vec<u32> {
    tokio::time::timeout(DEFAULT_EVENT_TIMEOUT, async {
        loop {
            if let Ok(contents) = fs::read_to_string(marker_path) {
                let pids: Vec<u32> = contents
                    .split_whitespace()
                    .filter_map(|raw| raw.parse::<u32>().ok())
                    .collect();
                if pids.len() >= 2 {
                    return pids;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for fixture to record child and grandchild PIDs")
}

async fn wait_for_process_group_gone(pids: &[u32]) {
    let pgid = pids[0];
    tokio::time::timeout(BOUNDED_TEARDOWN_MAX, async {
        loop {
            let all_dead = pids
                .iter()
                .all(|&pid| pid > 0 && !symphony_core::probe_process_alive(pid));
            if all_dead
                && symphony_core::probe_process_group(pgid) == symphony_core::GroupProbe::Gone
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "process group {pgid} (pids {pids:?}) remained alive after dropping in-progress future"
        )
    });
}

fn assert_explicit_capability_reasons(caps: &ProviderCapabilities) {
    for (name, status) in caps.all_entries() {
        match status {
            CapabilityStatus::Supported => {}
            CapabilityStatus::Unsupported { reason } | CapabilityStatus::Unknown { reason } => {
                assert!(
                    !reason.trim().is_empty(),
                    "capability `{name}` reported Unsupported/Unknown without a non-empty reason"
                );
            }
        }
    }
}

fn initial_turn_input() -> TurnInput {
    TurnInput::Initial {
        prompt: "initial prompt".to_owned(),
        controller_feedback: None,
    }
}

async fn open_and_expect_thread_started(agent: &dyn Agent, ctx: &RunContext) -> Box<dyn Session> {
    let mut session = agent.open(ctx.clone()).await.expect("open adapter session");
    assert_eq!(session.generation(), ctx.generation);
    let first = next_event_bounded(&mut *session).await;
    assert_eq!(
        first,
        SessionEvent::ThreadStarted {
            thread_id: session.session_id().to_owned()
        }
    );
    session
}

async fn start_initial_turn(session: &mut dyn Session) -> String {
    let turn_id = session
        .start_turn(initial_turn_input())
        .await
        .expect("start initial turn");
    let started = next_event_bounded(session).await;
    assert_eq!(
        started,
        SessionEvent::TurnStarted {
            thread_id: session.session_id().to_owned(),
            turn_id: turn_id.clone()
        }
    );
    turn_id
}

async fn next_event_bounded(session: &mut dyn Session) -> SessionEvent {
    tokio::time::timeout(DEFAULT_EVENT_TIMEOUT, session.next_event())
        .await
        .expect("timed out waiting for session event")
        .expect("session event stream closed unexpectedly")
}

async fn wait_for_turn_completed(session: &mut dyn Session) -> TurnOutcome {
    loop {
        if let SessionEvent::TurnCompleted { outcome, .. } = next_event_bounded(session).await {
            return outcome;
        }
    }
}

async fn close_session_bounded(session: Box<dyn Session>) {
    tokio::time::timeout(BOUNDED_TEARDOWN_MAX, session.close())
        .await
        .expect("timed out closing session")
        .expect("session close failed");
}

fn git(repo: &Path, args: &[&str]) -> String {
    let output = Command::new("/usr/bin/git")
        .current_dir(repo)
        .args([
            "-c",
            "user.name=ContractFixture",
            "-c",
            "user.email=contract@example.invalid",
        ])
        .args(args)
        .output()
        .expect("run git in contract fixture");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}
