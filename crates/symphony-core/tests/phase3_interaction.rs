//! Phase 3 core unit and contract tests for human interaction on the shared engine.
//!
//! Covers milestone 3A (mode policy, precedence, safe checkpoints), 3B (Supervised
//! approval, restart persistence, obsolete replay refusal), 3C (Collaborate ownership,
//! edit-conflict refusal, session messaging capability), and 3D (Learn workflow).

#[path = "support/fixture_route.rs"]
mod fixture_route;

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use symphony_core::{
    AgentError, BoxFuture, ClaimRequest, ConsequentialAction, Dispatchability, ExecutionMode,
    InteractionDecision, InteractionRequestKind, InteractionRequestStatus, Journal, JournalError,
    JournalState, LearnStage, ModeChangeTiming, ModeSource, ProgressEvent, ProjectDb, Scheduler,
    SystemClock, Task, TaskId, TaskOwner, Tracker, TrackerError, TrackerId, TrackerState,
    WorkerCommand, WorkerEvent, WorkerEventEnvelope, WorkerLaunch, WorkerSpawner, Workflow,
    WorkflowDigest, admissible_journal_reservation, check_permission_expansion,
    resolve_effective_mode,
};

// ---------------------------------------------------------------------------
// Shared fixtures
// ---------------------------------------------------------------------------

fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 5, 1, 9, 0, 0).unwrap()
}

fn tracker_id() -> TrackerId {
    TrackerId::new("scripted").unwrap()
}

fn task_id(raw: &str) -> TaskId {
    TaskId::new(raw).unwrap()
}

fn workflow_digest() -> WorkflowDigest {
    WorkflowDigest::from_bytes(b"phase3-interaction-tests")
}

fn workflow_doc(interaction_block: &str) -> String {
    format!(
        r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-phase3-worktrees
  base_ref: refs/heads/main
polling:
  interval_seconds: 30
agent:
  max_concurrent_agents: 1
{interaction_block}codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
Task {{{{ issue.identifier }}}}
"#
    )
}

fn make_journal() -> Journal {
    let db = ProjectDb::open_in_memory_inline().expect("in-memory db");
    Journal::new(db).expect("journal schema")
}

fn file_journal(path: &Path) -> Journal {
    Journal::new(ProjectDb::open(path).expect("file db")).expect("journal schema")
}

async fn initialize(
    journal: &Journal,
    id: &TaskId,
    mode: ExecutionMode,
    owner: TaskOwner,
    workspace_key: Option<&str>,
) -> symphony_core::JournalTaskRecord {
    journal
        .initialize_task_interaction(
            &tracker_id(),
            id,
            None,
            mode,
            owner,
            None,
            workspace_key.map(str::to_owned),
            now(),
        )
        .await
        .expect("initialize interaction metadata")
}

async fn claim(journal: &Journal, id: &TaskId) -> u64 {
    journal
        .claim_task_atomic(
            ClaimRequest {
                resolved_route: None,
                tracker_id: tracker_id(),
                task_id: id.clone(),
                expected_tracker_revision: 1,
                expected_retry_generation: None,
                required_labels: Vec::new(),
                workflow_digest: workflow_digest(),
                max_task_turns: 20,
                task_timeout_seconds: 3600,
                now: now(),
            },
            None,
        )
        .await
        .expect("task claim")
        .generation
}

async fn get(journal: &Journal, id: &TaskId) -> symphony_core::JournalTaskRecord {
    journal
        .get_task(&tracker_id(), id)
        .await
        .expect("journal read")
        .expect("task record")
}

// ---------------------------------------------------------------------------
// 3A: Mode policy, precedence, parsing, and permission-expansion checks
// ---------------------------------------------------------------------------

#[test]
fn a_mode_resolution_prefers_task_then_project_then_global_then_default() {
    let resolved = resolve_effective_mode(
        Some(ExecutionMode::Learn),
        Some(ExecutionMode::Supervised),
        Some(ExecutionMode::Collaborate),
    );
    assert_eq!(resolved.mode, ExecutionMode::Learn);
    assert_eq!(resolved.source, ModeSource::Task);

    let resolved = resolve_effective_mode(
        None,
        Some(ExecutionMode::Supervised),
        Some(ExecutionMode::Collaborate),
    );
    assert_eq!(resolved.mode, ExecutionMode::Supervised);
    assert_eq!(resolved.source, ModeSource::Project);

    let resolved = resolve_effective_mode(None, None, Some(ExecutionMode::Collaborate));
    assert_eq!(resolved.mode, ExecutionMode::Collaborate);
    assert_eq!(resolved.source, ModeSource::Global);

    let resolved = resolve_effective_mode(None, None, None);
    assert_eq!(resolved.mode, ExecutionMode::Auto);
    assert_eq!(resolved.source, ModeSource::Default);
}

#[test]
fn a_workflow_parses_optional_interaction_frontmatter() {
    let default = Workflow::parse_str(&workflow_doc("")).expect("default workflow");
    assert_eq!(default.config.interaction.mode, None);
    assert_eq!(
        default.config.interaction.consequential_actions,
        vec![ConsequentialAction::Edit, ConsequentialAction::Delete]
    );

    let configured = Workflow::parse_str(&workflow_doc(
        "interaction:\n  mode: supervised\n  consequential_actions:\n    - edit\n",
    ))
    .expect("interaction workflow");
    assert_eq!(
        configured.config.interaction.mode,
        Some(ExecutionMode::Supervised)
    );
    assert_eq!(
        configured.config.interaction.consequential_actions,
        vec![ConsequentialAction::Edit]
    );
    assert!(
        configured
            .config
            .interaction
            .requires_approval_for(ConsequentialAction::Edit)
    );
    assert!(
        !configured
            .config
            .interaction
            .requires_approval_for(ConsequentialAction::Delete)
    );

    // Unsupported `command` gate must be rejected fail-closed with its field name.
    let err = Workflow::parse_str(&workflow_doc(
        "interaction:\n  mode: supervised\n  consequential_actions:\n    - edit\n    - command\n",
    ))
    .expect_err("command gate must be rejected while approval_policy is pinned to never");
    match err {
        symphony_core::WorkflowError::InvalidField { field, reason } => {
            assert_eq!(field, "interaction.consequential_actions");
            assert!(
                reason.contains("command") && reason.contains("never"),
                "unexpected rejection reason: {reason}"
            );
        }
        other => {
            panic!("expected InvalidField for interaction.consequential_actions, got {other:?}")
        }
    }

    // Unknown fields under `interaction` are rejected by strict parsing.
    assert!(Workflow::parse_str(&workflow_doc("interaction:\n  bogus: true\n")).is_err());
}

#[test]
fn a_permission_expansion_flags_relaxed_mode_or_removed_gate_and_ignores_narrowing() {
    let supervised = Workflow::parse_str(&workflow_doc(
        "interaction:\n  mode: supervised\n  consequential_actions:\n    - edit\n    - delete\n",
    ))
    .expect("supervised workflow");
    let auto = Workflow::parse_str(&workflow_doc(
        "interaction:\n  mode: auto\n  consequential_actions:\n    - edit\n    - delete\n",
    ))
    .expect("auto workflow");

    // Relaxing `supervised -> auto` expands execution authority.
    match check_permission_expansion(&supervised.config, &auto.config) {
        symphony_core::PermissionChange::Expanded { reasons } => {
            assert!(
                reasons
                    .iter()
                    .any(|reason| reason.contains("interaction.mode relaxed")),
                "expected mode relaxation reason, got {reasons:?}"
            );
        }
        symphony_core::PermissionChange::UnchangedOrNarrowed => {
            panic!("relaxing interaction.mode must require authorization")
        }
    }

    // Narrowing `auto -> supervised` keeps authority unchanged or narrower.
    assert_eq!(
        check_permission_expansion(&auto.config, &supervised.config),
        symphony_core::PermissionChange::UnchangedOrNarrowed
    );

    // Removing a consequential-action gate expands execution authority.
    let mut removed_gate = supervised.config.clone();
    removed_gate
        .interaction
        .consequential_actions
        .retain(|action| *action != ConsequentialAction::Delete);
    match check_permission_expansion(&supervised.config, &removed_gate) {
        symphony_core::PermissionChange::Expanded { reasons } => {
            assert!(
                reasons
                    .iter()
                    .any(|reason| reason.contains("consequential_actions removed")),
                "expected gate-removal reason, got {reasons:?}"
            );
        }
        symphony_core::PermissionChange::UnchangedOrNarrowed => {
            panic!("removing a supervised approval gate must require authorization")
        }
    }

    // Adding a gate back is narrowing and needs no authorization.
    assert_eq!(
        check_permission_expansion(&removed_gate, &supervised.config),
        symphony_core::PermissionChange::UnchangedOrNarrowed
    );
}

#[tokio::test]
async fn a_set_task_mode_is_immediate_when_queued_and_deferred_when_live() {
    let journal = make_journal();

    // Queued (not live): applies immediately and bumps the journal revision.
    let queued_task = task_id("mode-queued");
    let seeded = initialize(
        &journal,
        &queued_task,
        ExecutionMode::Auto,
        TaskOwner::Agent,
        None,
    )
    .await;
    assert_eq!(seeded.state, JournalState::Queued);
    let receipt = journal
        .set_task_mode(
            &tracker_id(),
            &queued_task,
            ExecutionMode::Supervised,
            now(),
        )
        .await
        .expect("immediate mode change");
    assert_eq!(receipt.takes_effect, ModeChangeTiming::Immediate);
    assert_eq!(receipt.effective_mode, ExecutionMode::Supervised);
    assert_eq!(receipt.pending_mode, None);
    assert_eq!(receipt.journal_revision, seeded.journal_revision + 1);
    let queued = get(&journal, &queued_task).await;
    assert_eq!(queued.effective_mode, ExecutionMode::Supervised);
    assert_eq!(queued.task_mode_override, Some(ExecutionMode::Supervised));
    assert_eq!(queued.pending_mode, None);

    // Live (`Preparing`): queues `pending_mode` for the next safe checkpoint.
    let live_task = task_id("mode-live");
    initialize(
        &journal,
        &live_task,
        ExecutionMode::Auto,
        TaskOwner::Agent,
        None,
    )
    .await;
    let generation = claim(&journal, &live_task).await;
    let live = get(&journal, &live_task).await;
    assert_eq!(live.state, JournalState::Preparing);
    let receipt = journal
        .set_task_mode(&tracker_id(), &live_task, ExecutionMode::Supervised, now())
        .await
        .expect("deferred mode change");
    assert_eq!(receipt.takes_effect, ModeChangeTiming::NextSafeCheckpoint);
    assert_eq!(receipt.effective_mode, ExecutionMode::Auto);
    assert_eq!(receipt.pending_mode, Some(ExecutionMode::Supervised));
    let pending = get(&journal, &live_task).await;
    assert_eq!(pending.effective_mode, ExecutionMode::Auto);
    assert_eq!(pending.pending_mode, Some(ExecutionMode::Supervised));

    // Safe checkpoint promotes the pending mode and clears it.
    let applied = journal
        .apply_pending_mode_checkpoint(
            &tracker_id(),
            &live_task,
            generation,
            ExecutionMode::Supervised,
            now(),
        )
        .await
        .expect("apply pending mode checkpoint");
    assert_eq!(applied.effective_mode, ExecutionMode::Supervised);
    assert_eq!(applied.task_mode_override, Some(ExecutionMode::Supervised));
    assert_eq!(applied.pending_mode, None);
    assert!(applied.journal_revision > pending.journal_revision);
}

#[tokio::test]
async fn a_checkpoint_tightening_invalidates_stale_approval_grants() {
    let journal = make_journal();
    let id = task_id("mode-grant");
    initialize(&journal, &id, ExecutionMode::Auto, TaskOwner::Agent, None).await;

    // Produce a bound approval grant against generation 1.
    let generation = claim(&journal, &id).await;
    let (awaiting, request) = journal
        .record_interaction_request(
            &tracker_id(),
            &id,
            generation,
            InteractionRequestKind::Approval,
            Some(ConsequentialAction::Edit),
            "edit src/lib.rs".to_owned(),
            None,
            Some("apply the proposed edit".to_owned()),
            1,
            None,
            now(),
        )
        .await
        .expect("record approval request");
    assert_eq!(awaiting.state, JournalState::AwaitingHuman);
    let (approved, _) = journal
        .resolve_interaction_request(
            &tracker_id(),
            &id,
            &request.request_id,
            request.bound_journal_revision,
            InteractionDecision::Approve,
            Some("approved once".to_owned()),
            now(),
        )
        .await
        .expect("approve request");
    assert_eq!(approved.state, JournalState::Queued);
    let grant = approved
        .approval_grant
        .clone()
        .expect("approval grant persisted");
    assert_eq!(grant.action, ConsequentialAction::Edit);
    assert_eq!(grant.approved_at_revision, approved.journal_revision);

    // Re-enter a live generation and tighten the mode at the next checkpoint.
    let generation = claim(&journal, &id).await;
    let receipt = journal
        .set_task_mode(&tracker_id(), &id, ExecutionMode::Supervised, now())
        .await
        .expect("queue tightening");
    assert_eq!(receipt.takes_effect, ModeChangeTiming::NextSafeCheckpoint);
    let applied = journal
        .apply_pending_mode_checkpoint(
            &tracker_id(),
            &id,
            generation,
            ExecutionMode::Supervised,
            now(),
        )
        .await
        .expect("apply tightening checkpoint");
    assert_eq!(applied.effective_mode, ExecutionMode::Supervised);
    assert!(
        applied.approval_grant.is_none(),
        "tightening the mode must invalidate unused approval grants"
    );
    assert!(applied.pending_request.is_none());
}

// ---------------------------------------------------------------------------
// 3A: Scheduler delivers a deferred mode change to a live worker
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_scheduler_delivers_apply_mode_change_and_promotes_checkpoint() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("phase3-mode.db");
    let workflow = Workflow::parse_str(&workflow_doc("")).expect("workflow");
    let task = open_task("live-mode-task");
    let journal = file_journal(&path);
    let reader = file_journal(&path);
    let worker = Arc::new(ScriptedWorker::default());

    let (scheduler, handle) = Scheduler::with_clock(
        workflow.config.clone(),
        workflow.digest.clone(),
        Arc::new(ScriptedTracker::new(vec![task.clone()])),
        journal,
        worker.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        Arc::new(SystemClock),
    );
    let run_task = tokio::spawn(scheduler.run());
    let (_, _, generation) = worker.wait_for_launch(&task.id).await;

    let receipt = handle
        .set_task_mode(task.id.clone(), ExecutionMode::Supervised)
        .await
        .expect("deferred mode change via scheduler");
    assert_eq!(receipt.takes_effect, ModeChangeTiming::NextSafeCheckpoint);
    assert_eq!(receipt.pending_mode, Some(ExecutionMode::Supervised));

    // The scheduler must forward the pending change to the live worker.
    let applied_cmd = worker.wait_for_mode_change(&task.id).await;
    match applied_cmd {
        WorkerCommand::ApplyModeChange {
            new_mode,
            more_restrictive,
        } => {
            assert_eq!(new_mode, ExecutionMode::Supervised);
            assert!(more_restrictive);
        }
        other => panic!("expected ApplyModeChange, got {other:?}"),
    }
    let pending = get(&reader, &task.id).await;
    assert_eq!(pending.effective_mode, ExecutionMode::Auto);
    assert_eq!(pending.pending_mode, Some(ExecutionMode::Supervised));

    // The worker acknowledges the checkpoint and the scheduler promotes the mode.
    worker
        .send(
            &task.id,
            WorkerEvent::ModeCheckpointApplied {
                new_mode: ExecutionMode::Supervised,
                note: Some("checkpoint after turn".to_owned()),
            },
            generation,
        )
        .await;
    let mut promoted = get(&reader, &task.id).await;
    for _ in 0..2000 {
        if promoted.effective_mode == ExecutionMode::Supervised && promoted.pending_mode.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
        promoted = get(&reader, &task.id).await;
    }
    assert_eq!(promoted.effective_mode, ExecutionMode::Supervised);
    assert_eq!(promoted.pending_mode, None);

    let _ = handle.shutdown("done".to_owned()).await;
    let _ = run_task.await;
}

// ---------------------------------------------------------------------------
// 3B: Supervised approval, input requests, restart persistence, replay refusal
// ---------------------------------------------------------------------------

#[tokio::test]
async fn b_approval_is_bound_to_request_and_revision_and_survives_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("phase3-approval.db");
    let id = task_id("approval-task");
    let generation;
    let request_id;
    let bound_revision;
    {
        let journal = file_journal(&path);
        initialize(
            &journal,
            &id,
            ExecutionMode::Supervised,
            TaskOwner::Agent,
            None,
        )
        .await;
        generation = claim(&journal, &id).await;
        let (awaiting, request) = journal
            .record_interaction_request(
                &tracker_id(),
                &id,
                generation,
                InteractionRequestKind::Approval,
                Some(ConsequentialAction::Command),
                "run cargo fmt".to_owned(),
                Some("formats the whole workspace".to_owned()),
                Some("review plan before format".to_owned()),
                1,
                None,
                now(),
            )
            .await
            .expect("record approval");
        assert_eq!(awaiting.state, JournalState::AwaitingHuman);
        assert_eq!(awaiting.pending_request.as_ref(), Some(&request));
        assert_eq!(request.bound_journal_revision, awaiting.journal_revision);
        assert_eq!(request.status, InteractionRequestStatus::Pending);
        assert_eq!(request.plan.as_deref(), Some("review plan before format"));
        request_id = request.request_id;
        bound_revision = request.bound_journal_revision;
    }

    // Simulated restart: reopening the same SQLite database preserves the pending request.
    let journal = file_journal(&path);
    let reopened = get(&journal, &id).await;
    assert_eq!(reopened.state, JournalState::AwaitingHuman);
    let pending = reopened
        .pending_request
        .clone()
        .expect("pending request survives restart");
    assert_eq!(pending.request_id, request_id);
    assert_eq!(pending.bound_journal_revision, bound_revision);
    assert_eq!(pending.kind, InteractionRequestKind::Approval);
    assert_eq!(pending.status, InteractionRequestStatus::Pending);

    // A wrong revision is refused and never grants approval.
    let stale = journal
        .resolve_interaction_request(
            &tracker_id(),
            &id,
            &request_id,
            bound_revision + 1,
            InteractionDecision::Approve,
            None,
            now(),
        )
        .await
        .expect_err("wrong revision must be refused");
    assert!(matches!(stale, JournalError::StaleRevision { .. }));
    let unchanged = get(&journal, &id).await;
    assert_eq!(unchanged.state, JournalState::AwaitingHuman);
    assert!(unchanged.approval_grant.is_none());

    // A valid approval binds a fresh grant to the new revision and requeues the task.
    let (approved, resolved) = journal
        .resolve_interaction_request(
            &tracker_id(),
            &id,
            &request_id,
            bound_revision,
            InteractionDecision::Approve,
            Some("format approved".to_owned()),
            now(),
        )
        .await
        .expect("valid approval");
    assert_eq!(approved.state, JournalState::Queued);
    assert_eq!(resolved.status, InteractionRequestStatus::Approved);
    let grant = approved.approval_grant.clone().expect("approval grant");
    assert_eq!(grant.request_id, request_id);
    assert_eq!(grant.action, ConsequentialAction::Command);
    assert_eq!(grant.approved_at_revision, approved.journal_revision);
    assert!(approved.pending_request.is_none());

    // Replaying the same request after resolution is refused as obsolete.
    let replay = journal
        .resolve_interaction_request(
            &tracker_id(),
            &id,
            &request_id,
            bound_revision,
            InteractionDecision::Approve,
            None,
            now(),
        )
        .await
        .expect_err("replay must be refused");
    assert!(matches!(replay, JournalError::ObsoleteRequest { .. }));
    let after_replay = get(&journal, &id).await;
    assert_eq!(after_replay.state, JournalState::Queued);
    assert_eq!(
        after_replay
            .approval_grant
            .as_ref()
            .map(|g| g.request_id.clone()),
        Some(request_id)
    );
}

#[tokio::test]
async fn b_rejection_blocks_and_input_answer_feeds_controller_feedback() {
    let journal = make_journal();

    // Rejection moves the task to `Blocked` and clears any grant.
    let rejected_task = task_id("reject-task");
    initialize(
        &journal,
        &rejected_task,
        ExecutionMode::Supervised,
        TaskOwner::Agent,
        None,
    )
    .await;
    let generation = claim(&journal, &rejected_task).await;
    let (_, request) = journal
        .record_interaction_request(
            &tracker_id(),
            &rejected_task,
            generation,
            InteractionRequestKind::Approval,
            Some(ConsequentialAction::Delete),
            "delete build artifacts".to_owned(),
            None,
            None,
            1,
            None,
            now(),
        )
        .await
        .expect("record approval");
    let (blocked, resolved) = journal
        .resolve_interaction_request(
            &tracker_id(),
            &rejected_task,
            &request.request_id,
            request.bound_journal_revision,
            InteractionDecision::Reject,
            Some("do not delete".to_owned()),
            now(),
        )
        .await
        .expect("reject request");
    assert_eq!(blocked.state, JournalState::Blocked);
    assert_eq!(resolved.status, InteractionRequestStatus::Rejected);
    assert!(blocked.approval_grant.is_none());
    assert!(
        blocked
            .block_reason
            .as_deref()
            .is_some_and(|reason| reason.contains("do not delete"))
    );

    // Ambiguous requirements surface as an input request; answering requeues with feedback.
    let input_task = task_id("input-task");
    initialize(
        &journal,
        &input_task,
        ExecutionMode::Supervised,
        TaskOwner::Agent,
        None,
    )
    .await;
    let generation = claim(&journal, &input_task).await;
    let (awaiting, request) = journal
        .record_interaction_request(
            &tracker_id(),
            &input_task,
            generation,
            InteractionRequestKind::Input,
            None,
            "which module owns retry sizing?".to_owned(),
            None,
            None,
            1,
            None,
            now(),
        )
        .await
        .expect("record input request");
    assert_eq!(awaiting.state, JournalState::AwaitingHuman);
    let (answered, resolved) = journal
        .resolve_interaction_request(
            &tracker_id(),
            &input_task,
            &request.request_id,
            request.bound_journal_revision,
            InteractionDecision::Answer,
            Some("scheduler.rs owns retry backoff".to_owned()),
            now(),
        )
        .await
        .expect("answer input request");
    assert_eq!(answered.state, JournalState::Queued);
    assert_eq!(resolved.status, InteractionRequestStatus::Answered);
    let feedback = answered.controller_feedback.expect("controller feedback");
    assert!(feedback.contains("scheduler.rs owns retry backoff"));
    assert!(answered.pending_request.is_none());
}

#[tokio::test]
async fn b_worker_approval_event_pauses_and_scheduler_approval_resumes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("phase3-approval-event.db");
    let workflow = Workflow::parse_str(&workflow_doc("")).expect("workflow");
    let task = open_task("approval-event-task");
    let journal = file_journal(&path);
    let reader = file_journal(&path);
    let worker = Arc::new(ScriptedWorker::default());
    let (scheduler, handle) = Scheduler::with_clock(
        workflow.config.clone(),
        workflow.digest.clone(),
        Arc::new(ScriptedTracker::new(vec![task.clone()])),
        journal,
        worker.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        Arc::new(SystemClock),
    );
    let run_task = tokio::spawn(scheduler.run());
    let (_, _, generation) = worker.wait_for_launch(&task.id).await;

    worker
        .send(
            &task.id,
            WorkerEvent::ApprovalRequired {
                action: ConsequentialAction::Edit,
                summary: "edit src/scheduler.rs".to_owned(),
                detail: Some("changes dispatch ordering".to_owned()),
                plan: Some("1. edit\n2. run tests".to_owned()),
                teardown_receipt: None,
            },
            generation,
        )
        .await;

    let mut awaiting = get(&reader, &task.id).await;
    for _ in 0..2000 {
        if awaiting.state == JournalState::AwaitingHuman && awaiting.pending_request.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
        awaiting = get(&reader, &task.id).await;
    }
    assert_eq!(awaiting.state, JournalState::AwaitingHuman);
    let pending = awaiting.pending_request.clone().expect("pending approval");
    assert_eq!(pending.kind, InteractionRequestKind::Approval);
    assert_eq!(pending.action, Some(ConsequentialAction::Edit));
    assert_eq!(pending.bound_journal_revision, awaiting.journal_revision);
    assert_eq!(pending.plan.as_deref(), Some("1. edit\n2. run tests"));

    let (approved, resolved) = handle
        .resolve_interaction_request(
            task.id.clone(),
            pending.request_id.clone(),
            awaiting.journal_revision,
            InteractionDecision::Approve,
            Some("approved via scheduler".to_owned()),
        )
        .await
        .expect("scheduler approval");
    assert_eq!(approved.state, JournalState::Queued);
    assert_eq!(resolved.status, InteractionRequestStatus::Approved);
    assert_eq!(
        approved.approval_grant.as_ref().map(|g| g.action),
        Some(ConsequentialAction::Edit)
    );

    let _ = handle.shutdown("done".to_owned()).await;
    let _ = run_task.await;
}

// ---------------------------------------------------------------------------
// 3C: Collaborate ownership, edit conflicts, and session messaging capability
// ---------------------------------------------------------------------------

#[tokio::test]
async fn c_human_owned_tasks_are_excluded_from_agent_admission() {
    let journal = make_journal();
    let human = task_id("human-owned");
    let record = initialize(
        &journal,
        &human,
        ExecutionMode::Collaborate,
        TaskOwner::Human,
        None,
    )
    .await;
    assert_eq!(record.owner, TaskOwner::Human);
    assert_eq!(record.state, JournalState::AwaitingHuman);
    assert_eq!(admissible_journal_reservation(Some(&record), now()), None);

    let agent = task_id("agent-owned");
    let record = initialize(
        &journal,
        &agent,
        ExecutionMode::Collaborate,
        TaskOwner::Agent,
        None,
    )
    .await;
    assert_eq!(record.owner, TaskOwner::Agent);
    assert_eq!(
        admissible_journal_reservation(Some(&record), now()),
        Some(None)
    );
}

#[tokio::test]
async fn c_ownership_transfer_and_overlapping_workspace_keys_are_refused() {
    let journal = make_journal();

    // Cannot hand a live task's edit ownership to a human worker.
    let live = task_id("live-owner");
    initialize(
        &journal,
        &live,
        ExecutionMode::Collaborate,
        TaskOwner::Agent,
        None,
    )
    .await;
    claim(&journal, &live).await;
    let conflict = journal
        .set_task_owner(&tracker_id(), &live, TaskOwner::Human, now())
        .await
        .expect_err("live ownership transfer must be refused");
    match conflict {
        JournalError::OwnershipConflict {
            task_id: id,
            reason,
        } => {
            assert_eq!(id, live.as_str());
            assert!(reason.contains("worker is active"));
        }
        other => panic!("expected OwnershipConflict, got {other:?}"),
    }

    // Two active tasks cannot claim the same edit workspace key.
    let first = task_id("workspace-a");
    let second = task_id("workspace-b");
    initialize(
        &journal,
        &first,
        ExecutionMode::Collaborate,
        TaskOwner::Agent,
        Some("shared-worktree"),
    )
    .await;
    let conflict = journal
        .initialize_task_interaction(
            &tracker_id(),
            &second,
            None,
            ExecutionMode::Collaborate,
            TaskOwner::Agent,
            None,
            Some("shared-worktree".to_owned()),
            now(),
        )
        .await
        .expect_err("overlapping edit ownership must be refused");
    match conflict {
        JournalError::OwnershipConflict {
            task_id: id,
            reason,
        } => {
            assert_eq!(id, second.as_str());
            assert!(reason.contains("shared-worktree"));
        }
        other => panic!("expected OwnershipConflict, got {other:?}"),
    }
}

#[tokio::test]
async fn c_session_messaging_requires_a_capable_active_adapter() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("phase3-session.db");
    let workflow = Workflow::parse_str(&workflow_doc("")).expect("workflow");
    let task = open_task("session-task");
    let journal = file_journal(&path);
    let worker = Arc::new(ScriptedWorker::default());
    let (scheduler, handle) = Scheduler::with_clock(
        workflow.config.clone(),
        workflow.digest.clone(),
        Arc::new(ScriptedTracker::new(vec![task.clone()])),
        journal,
        worker.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        Arc::new(SystemClock),
    );
    let run_task = tokio::spawn(scheduler.run());
    worker.wait_for_launch(&task.id).await;

    // No active session for this task: communication is unsupported.
    let none = handle
        .send_session_message(task_id("missing-session"), "hello".to_owned())
        .await
        .expect_err("no active session must be unsupported");
    assert!(matches!(none, JournalError::UnsupportedOperation { .. }));

    // The adapter reports that it cannot deliver live messages.
    let refused = handle
        .send_session_message(task.id.clone(), "adapter-unsupported".to_owned())
        .await
        .expect_err("adapter refusal must be unsupported");
    match refused {
        JournalError::UnsupportedOperation { reason } => {
            assert!(reason.contains("does not support live session messaging"));
        }
        other => panic!("expected UnsupportedOperation, got {other:?}"),
    }

    // A capable adapter delivers the message.
    let delivered = handle
        .send_session_message(task.id.clone(), "please rebase".to_owned())
        .await
        .expect("delivered session message");
    assert!(delivered.delivered);
    assert_eq!(delivered.task_id, task.id);
    assert_eq!(delivered.detail, "delivered");

    let _ = handle.shutdown("done".to_owned()).await;
    let _ = run_task.await;
}

// ---------------------------------------------------------------------------
// 3D: Learn explanation, progressive hints, human attempt, and review
// ---------------------------------------------------------------------------

#[tokio::test]
async fn d_learn_explanation_persists_and_human_turn_survives_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("phase3-learn.db");
    let id = task_id("learn-task");
    let generation;
    {
        let journal = file_journal(&path);
        initialize(&journal, &id, ExecutionMode::Learn, TaskOwner::Agent, None).await;
        generation = claim(&journal, &id).await;
        let record = journal
            .record_learn_explanation(
                &tracker_id(),
                &id,
                generation,
                "Dispatch is owned by scheduler.rs".to_owned(),
                vec!["crates/symphony-core/src/scheduler.rs".to_owned()],
                vec![
                    "start at run_tick".to_owned(),
                    "then inspect claim".to_owned(),
                ],
                None,
                now(),
            )
            .await
            .expect("record learn explanation");
        assert_eq!(record.state, JournalState::AwaitingHuman);
        assert_eq!(record.owner, TaskOwner::Human);
        let learn = record.learn_state.clone().expect("learn state");
        assert_eq!(learn.stage, LearnStage::AwaitingHumanAttempt);
        assert_eq!(
            learn.explanation.as_deref(),
            Some("Dispatch is owned by scheduler.rs")
        );
        assert_eq!(
            learn.grounded_files,
            vec!["crates/symphony-core/src/scheduler.rs"]
        );
        assert_eq!(learn.hints.len(), 2);
        assert_eq!(learn.hints_revealed, 0);
    }

    // Simulated restart preserves the explanation, grounded files, hints, and human turn.
    let journal = file_journal(&path);
    let reopened = get(&journal, &id).await;
    assert_eq!(reopened.state, JournalState::AwaitingHuman);
    assert_eq!(reopened.owner, TaskOwner::Human);
    let learn = reopened
        .learn_state
        .clone()
        .expect("learn state survives restart");
    assert_eq!(learn.stage, LearnStage::AwaitingHumanAttempt);
    assert_eq!(
        learn.explanation.as_deref(),
        Some("Dispatch is owned by scheduler.rs")
    );
    assert_eq!(learn.grounded_files.len(), 1);
    assert_eq!(learn.hints.len(), 2);

    // Hints are revealed progressively one at a time, never past the end.
    let (record, first) = journal
        .reveal_learn_hint(&tracker_id(), &id, now())
        .await
        .expect("reveal first hint");
    assert_eq!(first.as_deref(), Some("start at run_tick"));
    assert_eq!(record.learn_state.as_ref().unwrap().hints_revealed, 1);
    let (record, second) = journal
        .reveal_learn_hint(&tracker_id(), &id, now())
        .await
        .expect("reveal second hint");
    assert_eq!(second.as_deref(), Some("then inspect claim"));
    assert_eq!(record.learn_state.as_ref().unwrap().hints_revealed, 2);
    assert_eq!(
        record.learn_state.as_ref().unwrap().revealed_hints(),
        [
            "start at run_tick".to_owned(),
            "then inspect claim".to_owned()
        ]
    );
    let (record, exhausted) = journal
        .reveal_learn_hint(&tracker_id(), &id, now())
        .await
        .expect("reveal past end");
    assert_eq!(exhausted, None);
    assert_eq!(record.learn_state.as_ref().unwrap().hints_revealed, 2);

    // Submitting the human attempt records its digest, requeues for read-only review,
    // and remains admissible despite human ownership.
    let submitted = journal
        .submit_learn_attempt(
            &tracker_id(),
            &id,
            Some("sha256:human-attempt".to_owned()),
            Some("implemented my own dispatch loop".to_owned()),
            now(),
        )
        .await
        .expect("submit learn attempt");
    assert_eq!(submitted.state, JournalState::Queued);
    assert_eq!(submitted.owner, TaskOwner::Human);
    let learn = submitted.learn_state.clone().expect("learn state");
    assert_eq!(learn.stage, LearnStage::Reviewing);
    assert_eq!(
        learn.human_attempt_digest.as_deref(),
        Some("sha256:human-attempt")
    );
    assert_eq!(
        admissible_journal_reservation(Some(&submitted), now()),
        Some(None),
        "Learn review is the one read-only path admissible for a human-owned task"
    );

    // Read-only review completes into `HumanReview` with a preserved human attempt.
    let reviewed = journal
        .record_learn_review(
            &tracker_id(),
            &id,
            generation,
            "Good decomposition; extract the claim policy".to_owned(),
            "You learned how admission gates dispatch".to_owned(),
            true,
            "sha256:reviewed-content".to_owned(),
            None,
            None,
            now(),
        )
        .await
        .expect("record learn review");
    assert_eq!(reviewed.state, JournalState::HumanReview);
    let learn = reviewed.learn_state.clone().expect("learn state");
    assert_eq!(learn.stage, LearnStage::Completed);
    assert_eq!(
        learn.learning_summary.as_deref(),
        Some("You learned how admission gates dispatch")
    );
    assert_eq!(learn.human_attempt_preserved, Some(true));
    assert_eq!(
        learn.human_attempt_digest.as_deref(),
        Some("sha256:human-attempt")
    );
    assert_eq!(
        reviewed.verified_content_digest.as_deref(),
        Some("sha256:reviewed-content")
    );
}

#[tokio::test]
async fn d_learn_rejects_hints_and_attempts_outside_the_human_turn() {
    let journal = make_journal();
    let id = task_id("learn-invalid");
    initialize(&journal, &id, ExecutionMode::Learn, TaskOwner::Agent, None).await;
    let generation = claim(&journal, &id).await;

    // No explanation yet: neither hints nor attempts are valid.
    let hint_err = journal
        .reveal_learn_hint(&tracker_id(), &id, now())
        .await
        .expect_err("hints require an explanation");
    assert!(matches!(hint_err, JournalError::InvalidTransition { .. }));
    let submit_err = journal
        .submit_learn_attempt(&tracker_id(), &id, None, None, now())
        .await
        .expect_err("attempt requires an explanation");
    assert!(matches!(submit_err, JournalError::InvalidTransition { .. }));

    // After the review completes, further hint reveals are refused.
    journal
        .record_learn_explanation(
            &tracker_id(),
            &id,
            generation,
            "explanation".to_owned(),
            Vec::new(),
            vec!["only hint".to_owned()],
            None,
            now(),
        )
        .await
        .expect("record explanation");
    journal
        .submit_learn_attempt(&tracker_id(), &id, None, None, now())
        .await
        .expect("submit attempt");
    journal
        .record_learn_review(
            &tracker_id(),
            &id,
            generation,
            "feedback".to_owned(),
            "summary".to_owned(),
            true,
            "sha256:content".to_owned(),
            None,
            None,
            now(),
        )
        .await
        .expect("record review");
    let hint_err = journal
        .reveal_learn_hint(&tracker_id(), &id, now())
        .await
        .expect_err("hints are closed after review");
    assert!(matches!(hint_err, JournalError::InvalidTransition { .. }));
}

// ---------------------------------------------------------------------------
// Scripted tracker & worker adapters
// ---------------------------------------------------------------------------

fn open_task(id: &str) -> Task {
    Task {
        provider: None,
        category: None,
        tracker_id: tracker_id(),
        id: task_id(id),
        identifier: id.to_ascii_uppercase(),
        title: "Phase 3 scripted task".to_owned(),
        description: None,
        state: TrackerState::Open,
        revision: 1,
        created_at: Some(now()),
        updated_at: Some(now()),
        priority: Some(1),
        labels: Vec::new(),
        dependencies: Vec::new(),
        dispatchability: Dispatchability::Eligible,
    }
}

struct ScriptedTracker {
    tracker_id: TrackerId,
    tasks: Vec<Task>,
}

impl ScriptedTracker {
    fn new(tasks: Vec<Task>) -> Self {
        Self {
            tracker_id: tracker_id(),
            tasks,
        }
    }
}

impl Tracker for ScriptedTracker {
    fn tracker_id(&self) -> &TrackerId {
        &self.tracker_id
    }

    fn by_states<'a>(
        &'a self,
        states: &'a [TrackerState],
    ) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>> {
        let tasks: Vec<Task> = self
            .tasks
            .iter()
            .filter(|task| states.contains(&task.state))
            .cloned()
            .collect();
        Box::pin(async move { Ok(tasks) })
    }

    fn by_ids<'a>(&'a self, ids: &'a [TaskId]) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>> {
        let tasks: Vec<Task> = self
            .tasks
            .iter()
            .filter(|task| ids.contains(&task.id))
            .cloned()
            .collect();
        Box::pin(async move { Ok(tasks) })
    }
}

type CommandLog = Arc<Mutex<Vec<(TaskId, WorkerCommand)>>>;
type EventSenders = Arc<Mutex<HashMap<TaskId, tokio::sync::mpsc::Sender<WorkerEventEnvelope>>>>;
type LaunchLog = Arc<Mutex<Vec<(TaskId, TrackerId, u64)>>>;

#[derive(Default)]
struct ScriptedWorker {
    commands: CommandLog,
    events: EventSenders,
    launches: LaunchLog,
}

impl ScriptedWorker {
    async fn wait_for_launch(&self, id: &TaskId) -> (TaskId, TrackerId, u64) {
        for _ in 0..2000 {
            if let Some(found) = self
                .launches
                .lock()
                .unwrap()
                .iter()
                .find(|(task_id, _, _)| task_id == id)
                .cloned()
            {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        panic!("worker did not launch task `{id}`");
    }

    async fn wait_for_mode_change(&self, id: &TaskId) -> WorkerCommand {
        for _ in 0..2000 {
            if let Some(cmd) = self
                .commands
                .lock()
                .unwrap()
                .iter()
                .find(|(task_id, cmd)| {
                    task_id == id && matches!(cmd, WorkerCommand::ApplyModeChange { .. })
                })
                .map(|(_, cmd)| cmd.clone())
            {
                return cmd;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        panic!("worker did not receive an ApplyModeChange command for `{id}`");
    }

    async fn send(&self, id: &TaskId, event: WorkerEvent, generation: u64) {
        let sender = self
            .events
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .expect("worker event sender");
        sender
            .send(WorkerEventEnvelope {
                tracker_id: tracker_id(),
                task_id: id.clone(),
                generation,
                event,
            })
            .await
            .expect("send worker event");
    }
}

impl WorkerSpawner for ScriptedWorker {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        mut cmd_rx: tokio::sync::mpsc::Receiver<WorkerCommand>,
        event_tx: tokio::sync::mpsc::Sender<WorkerEventEnvelope>,
        _progress_tx: tokio::sync::mpsc::Sender<ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let task_id = launch.task_id.clone();
        let tracker_id = launch.tracker_id.clone();
        let generation = launch.generation;
        self.launches
            .lock()
            .unwrap()
            .push((task_id.clone(), tracker_id.clone(), generation));
        self.events
            .lock()
            .unwrap()
            .insert(task_id.clone(), event_tx.clone());
        let commands = self.commands.clone();
        Box::pin(async move {
            tokio::spawn(async move {
                while let Some(cmd) = cmd_rx.recv().await {
                    commands
                        .lock()
                        .unwrap()
                        .push((task_id.clone(), cmd.clone()));
                    match cmd {
                        WorkerCommand::Cancel { .. } => {
                            let _ = event_tx
                                .send(WorkerEventEnvelope {
                                    tracker_id: tracker_id.clone(),
                                    task_id: task_id.clone(),
                                    generation,
                                    event: WorkerEvent::TeardownComplete {
                                        receipt: None,
                                        was_canceled: true,
                                        was_shutdown: false,
                                    },
                                })
                                .await;
                            break;
                        }
                        WorkerCommand::Shutdown { .. } => {
                            let _ = event_tx
                                .send(WorkerEventEnvelope {
                                    tracker_id: tracker_id.clone(),
                                    task_id: task_id.clone(),
                                    generation,
                                    event: WorkerEvent::TeardownComplete {
                                        receipt: None,
                                        was_canceled: false,
                                        was_shutdown: true,
                                    },
                                })
                                .await;
                            break;
                        }
                        WorkerCommand::DeliverSessionMessage { message_id, text } => {
                            let delivered = text != "adapter-unsupported";
                            let detail = if delivered {
                                "delivered".to_owned()
                            } else {
                                "adapter does not support live session messaging".to_owned()
                            };
                            let _ = event_tx
                                .send(WorkerEventEnvelope {
                                    tracker_id: tracker_id.clone(),
                                    task_id: task_id.clone(),
                                    generation,
                                    event: WorkerEvent::SessionMessageResult {
                                        message_id,
                                        delivered,
                                        detail,
                                    },
                                })
                                .await;
                        }
                        WorkerCommand::InterruptTurn { .. }
                        | WorkerCommand::ApplyModeChange { .. } => {}
                    }
                }
            });
            Ok(())
        })
    }
}
