#![forbid(unsafe_code)]

#[path = "../../symphony-core/tests/support/fixture_route.rs"]
mod fixture_route;

#[path = "support/contract.rs"]
mod contract;

use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use symphony_agents::{
    AuthorizedExecution, ProfileName, ReasoningEffort,
    codex::{CodexAgent, record_usage},
};
use symphony_core::{
    agent::{
        Agent, AgentError, FinalResultStatus, RunContext, Session, SessionEvent, TurnInput,
        TurnOutcome,
    },
    db::ProjectDb,
    domain::{Attempt, TaskId, TrackerId},
    journal::{Journal, JournalState, SeedJournalTask},
    workflow::{BaseRef, Workflow},
    worktree::WorktreeManager,
};
use tempfile::{TempDir, tempdir};

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/codex_stdio.py");

fn fixture_command(root: &Path, scenario: &str, marker: &Path) -> Vec<String> {
    let binary = fs::canonicalize("/usr/bin/python3").unwrap();
    let launcher = root.join("server");
    std::os::unix::fs::symlink(&binary, &launcher).unwrap();
    vec![
        launcher.to_str().unwrap().into(),
        FIXTURE.into(),
        scenario.into(),
        marker.to_str().unwrap().into(),
        binary.to_str().unwrap().into(),
        std::env::var("SYMPHONY_D_TRACE").unwrap_or_default(),
    ]
}

struct CodexContractDriver;

impl contract::AdapterContractDriver for CodexContractDriver {
    fn provider_id(&self) -> symphony_core::ProviderId {
        symphony_core::ProviderId::codex()
    }

    fn provider_config(
        &self,
        _env: &contract::ContractFixtureEnv,
    ) -> symphony_core::ProviderConfig {
        Workflow::parse_str(include_str!("../../../WORKFLOW.md"))
            .unwrap()
            .config
            .codex()
            .unwrap()
            .clone()
    }

    fn authorized_execution(&self) -> AuthorizedExecution {
        AuthorizedExecution {
            provider: self.provider_id(),
            account_class: symphony_core::AccountClass::ChatGpt,
            model: symphony_core::ModelId::new("gpt-6.2-sol").unwrap(),
            effort: Some(ReasoningEffort::High),
            profile: ProfileName::required(),
            approval_policy: symphony_core::ApprovalPolicy::OnRequest,
        }
    }

    fn expected_capabilities(&self) -> symphony_core::ProviderCapabilities {
        symphony_core::ProviderCapabilities::codex_observed()
    }

    fn build_agent(
        &self,
        scenario: contract::ContractScenario,
        env: &contract::ContractFixtureEnv,
    ) -> Box<dyn Agent> {
        use contract::ContractScenario::*;
        let scenario = match scenario {
            Discover => "discover",
            Happy => "happy",
            AuthError => "auth",
            UnsupportedModel => "unsupported",
            UnsupportedEffort => "effort",
            ReadOnlyBroader => "read_only_broader",
            ReadOnlyWorktreeWrite => "read_only_write",
            RateLimited => "rate",
            ApprovalRequest => "approval",
            InputRequest => "input",
            Usage => "usage",
            Interrupt => "interrupt",
            CrashDuringTurn => "disconnect",
            HangDiscovery => "hang",
            HangOpen => "hang_open",
        };
        let mut config = self.provider_config(env);
        config.command = fixture_command(&env.root_dir, scenario, &env.marker_path);
        Box::new(
            CodexAgent::from_provider_config(config, None)
                .unwrap()
                .with_worktree(env.worktree_manager.clone(), env.worktree_record.clone())
                .with_rpc_timeout(env.rpc_timeout),
        )
    }

    fn verify_clean_eof(
        &self,
        _scenario: contract::ContractScenario,
        env: &contract::ContractFixtureEnv,
    ) {
        assert_eq!(fs::read_to_string(&env.marker_path).unwrap(), "EOF");
    }
}

#[tokio::test]
async fn phase4_adapter_contract() {
    let report = contract::run_adapter_contract_suite(&CodexContractDriver).await;
    assert_eq!(report.provider, symphony_core::ProviderId::codex());
    for required_check in [
        "open_rechecks_authorization",
        "read_only_sandbox_scripted_fixture",
        "crash_bounded_teardown",
        "hang_bounded_teardown",
        "drop_in_progress_teardown",
    ] {
        assert!(
            report.checks_passed.contains(&required_check),
            "missing expected contract check `{required_check}` in {:?}",
            report.checks_passed
        );
    }
    assert!(report.open_checks.is_empty());
}

struct Fixture {
    _root: TempDir,
    agent: CodexAgent,
    context: RunContext,
    marker: PathBuf,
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

impl Fixture {
    fn new(scenario: &str, deadline: Duration) -> Self {
        let root = tempdir().unwrap();
        let repo = root.path().join("repo");
        fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-q"]);
        let tree = git(&repo, &["write-tree"]);
        let head = git(&repo, &["commit-tree", &tree, "-m", "fixture"]);
        let manager = WorktreeManager::new(&repo, root.path().join("worktrees")).unwrap();
        let task_id = TaskId::new("fixture").unwrap();
        let record = manager
            .prepare_worktree(&task_id, &BaseRef::CommitSha(head.clone()), None)
            .unwrap();
        let mut workflow = Workflow::parse_str(include_str!("../../../WORKFLOW.md")).unwrap();
        let marker = root.path().join("fixture-eof");
        workflow.config.codex_mut().unwrap().command =
            fixture_command(root.path(), scenario, &marker);
        let context = RunContext {
            native_approval: None,
            task_id,
            tracker_id: TrackerId::new("local").unwrap(),
            identifier: "FIXTURE".into(),
            generation: 7,
            attempt: Attempt::First,
            worktree_path: record.worktree_path.clone(),
            base_commit: Some(head),
            workflow_digest: workflow.digest,
            execution: AuthorizedExecution {
                provider: symphony_core::ProviderId::codex(),
                model: workflow.config.codex().unwrap().model.clone(),
                effort: Some(ReasoningEffort::High),
                profile: ProfileName::required(),
                approval_policy: workflow.config.codex().unwrap().approval_policy.clone(),
                account_class: workflow.config.codex().unwrap().account_class.clone(),
            },
            read_only: false,
        };
        let agent = CodexAgent::new(workflow.config, None)
            .unwrap()
            .with_worktree(manager, record)
            .with_rpc_timeout(deadline);
        Self {
            _root: root,
            agent,
            context,
            marker,
        }
    }

    async fn open(&self) -> Box<dyn Session> {
        let mut session = self.agent.open(self.context.clone()).await.unwrap();
        assert_eq!(session.generation(), 7);
        let event = next(&mut *session).await;
        assert_eq!(
            event,
            SessionEvent::ThreadStarted {
                thread_id: session.session_id().into()
            }
        );
        session
    }

    fn eof(&self) {
        assert_eq!(fs::read_to_string(&self.marker).unwrap(), "EOF");
    }

    fn now() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    async fn journal(&self, database: &Path) -> Journal {
        let journal = Journal::new(ProjectDb::open(database).unwrap()).unwrap();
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
                worktree_path: None,
                base_commit: None,
                now: Self::now(),
            })
            .await
            .unwrap();
        journal
    }
}

fn initial() -> TurnInput {
    TurnInput::Initial {
        prompt: "initial prompt".into(),
        controller_feedback: None,
    }
}

async fn next(session: &mut dyn Session) -> SessionEvent {
    tokio::time::timeout(Duration::from_secs(5), session.next_event())
        .await
        .unwrap()
        .unwrap()
}

async fn start(session: &mut dyn Session) -> String {
    let turn_id = session.start_turn(initial()).await.unwrap();
    assert_eq!(
        next(session).await,
        SessionEvent::TurnStarted {
            thread_id: session.session_id().into(),
            turn_id: turn_id.clone()
        }
    );
    turn_id
}

async fn completed(session: &mut dyn Session) -> TurnOutcome {
    loop {
        if let SessionEvent::TurnCompleted { outcome, .. } = next(session).await {
            return outcome;
        }
    }
}

#[tokio::test]
async fn d1_startup_correlation_continuation_and_eof() {
    let discovery = Fixture::new("discover", Duration::from_secs(4));
    let availability = discovery.agent.discover().await.unwrap();
    assert_eq!(
        availability.models.unwrap()[0].supported_efforts,
        [ReasoningEffort::High]
    );
    discovery.eof();

    let fixture = Fixture::new("happy", Duration::from_secs(4));
    let mut wrong_context = fixture.context.clone();
    wrong_context.worktree_path.push("unregistered");
    assert!(matches!(
        fixture.agent.open(wrong_context).await,
        Err(AgentError::PermissionDenied { .. })
    ));
    let mut session = fixture.open().await;
    assert_eq!(start(&mut *session).await, "turn-1");
    assert!(matches!(
        session.start_turn(initial()).await,
        Err(AgentError::Permanent { .. })
    ));
    assert_eq!(
        next(&mut *session).await,
        SessionEvent::OutputDelta {
            text: "partial".into()
        }
    );
    assert!(matches!(
        next(&mut *session).await,
        SessionEvent::ToolActivity { .. }
    ));
    assert!(
        matches!(completed(&mut *session).await, TurnOutcome::Completed { final_result }
        if final_result.status == FinalResultStatus::ReadyForReview && final_result.summary == "Ready")
    );
    let next_id = session
        .start_turn(TurnInput::Continuation {
            guidance: "Continue.".into(),
        })
        .await
        .unwrap();
    assert_eq!(next_id, "turn-2");
    assert_eq!(session.session_id(), "thread-a");
    assert!(matches!(
        completed(&mut *session).await,
        TurnOutcome::Completed { .. }
    ));
    session.close().await.unwrap();
    fixture.eof();
}

#[tokio::test]
async fn codex_accepts_matching_approval_fingerprint() {
    let mut fixture = Fixture::new("approved_command", Duration::from_secs(4));
    let operation = serde_json::json!([
        "codex",
        "item/commandExecution/requestApproval",
        "echo approved",
        fixture.context.worktree_path,
        null,
        null,
        null
    ]);
    fixture.context.native_approval = Some(
        symphony_core::WorkflowDigest::from_bytes(operation.to_string().as_bytes()).to_string(),
    );
    let mut session = fixture.open().await;
    start(&mut *session).await;
    assert!(matches!(
        completed(&mut *session).await,
        TurnOutcome::Completed { .. }
    ));
    session.close().await.unwrap();
    fixture.eof();
}

#[tokio::test]
async fn d2_denials_interrupt_and_invalid_results() {
    for scenario in [
        "approval",
        "input",
        "interrupt",
        "interrupt_reply_first",
        "missing",
        "bad_final",
        "ambiguous",
        "failed",
    ] {
        let fixture = Fixture::new(scenario, Duration::from_secs(4));
        let mut session = fixture.open().await;
        let journal = fixture
            .journal(&fixture._root.path().join("journal.sqlite"))
            .await;
        let context = &fixture.context;
        assert_eq!(
            journal
                .reserve_turn(
                    &context.tracker_id,
                    &context.task_id,
                    context.generation,
                    "reserved-1".into(),
                    Some(session.session_id().into()),
                    3,
                    Fixture::now()
                )
                .await
                .unwrap(),
            1
        );
        start(&mut *session).await;
        if matches!(scenario, "approval" | "input") {
            assert!(matches!(
                next(&mut *session).await,
                SessionEvent::OutputDelta { .. }
            ));
            assert!(matches!(
                next(&mut *session).await,
                SessionEvent::ToolActivity { .. }
            ));
        }
        match scenario {
            "approval" => {
                for request in ["command", "file", "permission"] {
                    assert!(
                        matches!(next(&mut *session).await, SessionEvent::ApprovalRequested { request_id, .. }
                    if request_id == request)
                    );
                }
            }
            "input" => assert!(matches!(
                next(&mut *session).await,
                SessionEvent::InputRequested { .. }
            )),
            "interrupt" | "interrupt_reply_first" => session.interrupt().await.unwrap(),
            _ => {}
        }
        let outcome = completed(&mut *session).await;
        match (scenario, outcome) {
            ("interrupt" | "interrupt_reply_first", TurnOutcome::Interrupted { .. }) => {}
            (
                "approval" | "input",
                TurnOutcome::Failed {
                    error: AgentError::PermissionDenied { .. },
                },
            ) => {}
            (
                _,
                TurnOutcome::Failed {
                    error: AgentError::Transient { message },
                },
            ) => {
                assert!(message.contains(if scenario == "failed" {
                    "disconnected"
                } else {
                    "protocol result error"
                }));
                let record = journal
                    .record_failure_and_schedule_retry(
                        &context.tracker_id,
                        &context.task_id,
                        context.generation,
                        message,
                        3,
                        10,
                        40,
                        5,
                        None,
                        Fixture::now(),
                    )
                    .await
                    .unwrap();
                assert_eq!(record.task_turns_used, 1);
                assert_eq!(record.state, JournalState::RetryWait);
                assert_eq!(record.failure_count, 1);
                assert_eq!(
                    record.retry_due_at,
                    Some(Fixture::now() + chrono::Duration::seconds(10))
                );
            }
            (scenario, other) => panic!("{scenario}: {other:?}"),
        }
        session.close().await.unwrap();
        fixture.eof();
    }
}

#[tokio::test]
async fn d3_transport_errors_and_limits() {
    let chunked = Fixture::new("chunked", Duration::from_secs(4));
    chunked.agent.discover().await.unwrap();
    chunked.eof();

    for scenario in [
        "oversize",
        "malformed",
        "wrong_id",
        "hang",
        "eof",
        "crash",
        "auth",
        "unsupported",
        "effort",
        "rate",
    ] {
        let fixture = Fixture::new(scenario, Duration::from_millis(750));
        let before = Instant::now();
        let error = fixture.agent.discover().await.unwrap_err();
        match (scenario, error) {
            ("oversize" | "malformed" | "wrong_id", AgentError::ProtocolMismatch { .. }) => {}
            ("eof" | "crash" | "hang", AgentError::Transient { .. }) => {}
            ("auth", AgentError::Authentication { .. }) => fixture.eof(),
            ("unsupported" | "effort", AgentError::Unsupported { .. }) => fixture.eof(),
            (
                "rate",
                AgentError::RateLimited {
                    reset_at: Some(reset),
                    ..
                },
            ) => {
                assert_eq!(reset.timestamp(), 4_102_444_800);
                fixture.eof();
            }
            (scenario, error) => panic!("{scenario}: {error:?}"),
        }
        if scenario == "hang" {
            assert!(before.elapsed() < Duration::from_secs(4));
            let pids: Vec<u32> = fs::read_to_string(&fixture.marker)
                .unwrap()
                .split_whitespace()
                .map(|raw| raw.parse::<u32>().unwrap())
                .collect();
            assert!(pids.len() >= 2);
            for pid in &pids {
                assert!(!symphony_core::probe_process_alive(*pid));
            }
            assert_eq!(
                symphony_core::probe_process_group(pids[0]),
                symphony_core::GroupProbe::Gone
            );
        }
    }

    let sandbox = Fixture::new("sandbox", Duration::from_secs(4));
    assert!(matches!(sandbox.agent.open(sandbox.context.clone()).await,
        Err(AgentError::PermissionDenied { message }) if message.contains("sandbox-exec")));
    sandbox.eof();
    let disconnected = Fixture::new("disconnect", Duration::from_secs(4));
    let mut session = disconnected.open().await;
    start(&mut *session).await;
    assert!(matches!(
        next(&mut *session).await,
        SessionEvent::TransportFailed {
            error: AgentError::Transient { .. }
        }
    ));
    session.close().await.unwrap();

    let delayed = Fixture::new("delayed", Duration::from_secs(4));
    let mut session = delayed.open().await;
    start(&mut *session).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(20), session.next_event())
            .await
            .is_err()
    );
    assert!(matches!(
        completed(&mut *session).await,
        TurnOutcome::Completed { .. }
    ));
    session.close().await.unwrap();
    delayed.eof();
}

#[tokio::test]
async fn d4_journal_replay_reset_unknown_and_advisory_budget() {
    let initial = Fixture::new("usage", Duration::from_secs(4));
    let database = initial._root.path().join("usage.sqlite");
    let mut journal = initial.journal(&database).await;
    let budget = 125;
    let mut previous = 0;
    let mut crossed = 0;
    for (scenario, expected) in [
        ("usage", &[100, 100, 100, 140][..]),
        ("usage_replay", &[140]),
        ("usage_new", &[150, 150]),
    ] {
        let fixture = Fixture::new(scenario, Duration::from_secs(4));
        let mut session = fixture.open().await;
        start(&mut *session).await;
        for (index, &total) in expected.iter().enumerate() {
            let event = next(&mut *session).await;
            let usage = record_usage(&journal, &fixture.context, &event, Fixture::now())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(usage.known_total_tokens, total);
            assert_eq!(
                usage.has_unknown_usage,
                scenario == "usage_new" && index == 1
            );
            assert_eq!(
                usage.reset_anomaly_detected,
                scenario != "usage" || index >= 2
            );
            if previous < budget && total >= budget {
                crossed += 1;
                assert_eq!((previous, total), (100, 140));
            }
            previous = total;
        }
        assert!(matches!(
            completed(&mut *session).await,
            TurnOutcome::Completed { .. }
        ));
        session.close().await.unwrap();
        fixture.eof();
        drop(journal);
        journal = Journal::new(ProjectDb::open(&database).unwrap()).unwrap();
    }
    assert_eq!(crossed, 1);
}

struct SingleTask(symphony_core::tracker::Task);

impl symphony_core::tracker::Tracker for SingleTask {
    fn tracker_id(&self) -> &TrackerId {
        &self.0.tracker_id
    }

    fn by_states<'a>(
        &'a self,
        states: &'a [symphony_core::tracker::TrackerState],
    ) -> symphony_core::tracker::BoxFuture<
        'a,
        Result<Vec<symphony_core::tracker::Task>, symphony_core::tracker::TrackerError>,
    > {
        Box::pin(async move {
            Ok(states
                .contains(&self.0.state)
                .then(|| self.0.clone())
                .into_iter()
                .collect())
        })
    }

    fn by_ids<'a>(
        &'a self,
        ids: &'a [TaskId],
    ) -> symphony_core::tracker::BoxFuture<
        'a,
        Result<Vec<symphony_core::tracker::Task>, symphony_core::tracker::TrackerError>,
    > {
        Box::pin(async move {
            Ok(ids
                .contains(&self.0.id)
                .then(|| self.0.clone())
                .into_iter()
                .collect())
        })
    }
}

struct FailedLaunch(AgentError);

impl symphony_core::agent::WorkerSpawner for FailedLaunch {
    fn spawn<'a>(
        &'a self,
        _: symphony_core::agent::WorkerLaunch,
        _: tokio::sync::mpsc::Receiver<symphony_core::agent::WorkerCommand>,
        _: tokio::sync::mpsc::Sender<symphony_core::agent::WorkerEventEnvelope>,
        _: tokio::sync::mpsc::Sender<symphony_core::agent::ProgressEvent>,
    ) -> symphony_core::tracker::BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(async { Err(self.0.clone()) })
    }
}

#[tokio::test]
async fn d3_scheduler_retries_cools_down_suspends_or_blocks() {
    use std::sync::Arc;
    use symphony_core::{
        journal::ProviderHealth,
        scheduler::Scheduler,
        tracker::{Dispatchability, Task, TrackerState},
    };

    for (scenario, state, health) in [
        ("eof", JournalState::RetryWait, None),
        (
            "rate",
            JournalState::Queued,
            Some(ProviderHealth::RateLimited),
        ),
        (
            "auth",
            JournalState::Queued,
            Some(ProviderHealth::Suspended),
        ),
        (
            "unsupported",
            JournalState::Queued,
            Some(ProviderHealth::Suspended),
        ),
        (
            "wrong_id",
            JournalState::Queued,
            Some(ProviderHealth::Suspended),
        ),
    ] {
        let fixture = Fixture::new(scenario, Duration::from_secs(4));
        let error = fixture.agent.discover().await.unwrap_err();
        let journal = Journal::new(ProjectDb::open_in_memory().unwrap()).unwrap();
        let workflow = Workflow::parse_str(include_str!("../../../WORKFLOW.md")).unwrap();
        let context = &fixture.context;
        let task = Task {
            provider: None,
            category: None,
            tracker_id: context.tracker_id.clone(),
            id: context.task_id.clone(),
            identifier: context.identifier.clone(),
            title: "Test provider failure".into(),
            description: None,
            state: TrackerState::Open,
            revision: 1,
            created_at: None,
            updated_at: None,
            priority: None,
            labels: Vec::new(),
            dependencies: Vec::new(),
            chain: None,
            dispatchability: Dispatchability::Eligible,
        };
        let (scheduler, handle) = Scheduler::new(
            workflow.config,
            workflow.digest,
            Arc::new(SingleTask(task)),
            journal.clone(),
            Arc::new(FailedLaunch(error)),
            std::sync::Arc::new(fixture_route::FixturePrecheck),
        );
        let running = tokio::spawn(scheduler.run());
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let status = handle.status().await.unwrap();
                let record = journal
                    .get_task(&context.tracker_id, &context.task_id)
                    .await
                    .unwrap();
                if let Some(record) = record
                    && record.state == state
                    && status.provider_status.as_ref().map(|status| status.health) == health
                {
                    assert_eq!(
                        record.failure_count,
                        u32::from(state == JournalState::RetryWait)
                    );
                    if scenario == "rate" {
                        assert_eq!(
                            status
                                .provider_status
                                .unwrap()
                                .rate_limit_reset_at
                                .unwrap()
                                .timestamp(),
                            4_102_444_800
                        );
                    }
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("scheduler decision timed out for {scenario}"));
        handle.shutdown("test complete".into()).await.unwrap();
        running.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn codex_workspace_write_network_and_approval() {
    let fixture = Fixture::new("standard", Duration::from_secs(4));
    let mut session = fixture.open().await;
    session
        .start_turn(TurnInput::Initial {
            prompt: "initial prompt".into(),
            controller_feedback: None,
        })
        .await
        .expect("Start a workspace-write network-enabled turn");
    session.close().await.expect("close Standard session");
    let wrong_echo = Fixture::new("standard_wrong_network", Duration::from_secs(4));
    assert!(matches!(
        wrong_echo.agent.open(wrong_echo.context.clone()).await,
        Err(AgentError::PermissionDenied { message }) if message.contains("thread/start")
    ));
}

#[tokio::test]
async fn codex_worktree_tmpdir_lifecycle_and_symlink_refusal() {
    // 1. Writable session creates `.symphony-tmp` inside the worktree and removes it on close.
    let writable = Fixture::new("standard", Duration::from_secs(4));
    let wt_tmp = writable.context.worktree_path.join(".symphony-tmp");
    assert!(!wt_tmp.exists());
    let mut session = writable.open().await;
    assert!(wt_tmp.is_dir());
    session
        .start_turn(TurnInput::Initial {
            prompt: "initial prompt".into(),
            controller_feedback: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        completed(&mut *session).await,
        TurnOutcome::Completed { .. }
    ));
    session.close().await.unwrap();
    writable.eof();
    assert!(!wt_tmp.exists(), ".symphony-tmp must be removed on close");

    // 2. Read-only session does not create `.symphony-tmp` in the worktree.
    let mut ro = Fixture::new("read_only_write", Duration::from_secs(4));
    ro.context.read_only = true;
    let ro_tmp = ro.context.worktree_path.join(".symphony-tmp");
    let mut ro_session = ro.open().await;
    assert!(
        !ro_tmp.exists(),
        "read-only session must not create .symphony-tmp"
    );
    start(&mut *ro_session).await;
    assert!(matches!(
        completed(&mut *ro_session).await,
        TurnOutcome::Completed { .. }
    ));
    ro_session.close().await.unwrap();
    ro.eof();

    // 3. Pre-existing `.symphony-tmp` symlink or regular file is refused before launching Codex.
    let symlink_fixture = Fixture::new("standard", Duration::from_secs(4));
    let symlink_tmp = symlink_fixture.context.worktree_path.join(".symphony-tmp");
    std::os::unix::fs::symlink("/tmp", &symlink_tmp).unwrap();
    assert!(matches!(
        symlink_fixture.agent.open(symlink_fixture.context.clone()).await,
        Err(AgentError::PermissionDenied { message }) if message.contains("symlink")
    ));

    let file_fixture = Fixture::new("standard", Duration::from_secs(4));
    let file_tmp = file_fixture.context.worktree_path.join(".symphony-tmp");
    fs::write(&file_tmp, "not a directory").unwrap();
    assert!(matches!(
        file_fixture.agent.open(file_fixture.context.clone()).await,
        Err(AgentError::PermissionDenied { message }) if message.contains("not a directory")
    ));
}
