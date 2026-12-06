//! Bounded, non-interactive plan proposal for `symphony run "<idea>"`.
//!
//! The planner makes at most one agent turn in a disposable read-only worktree. Any
//! provider, timeout, parse, or validation failure is reported to the caller, which then
//! falls back to a single task. Planning never mutates the project or the task tracker.

use std::collections::{BTreeSet, BinaryHeap, HashMap};
use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use symphony_core::{
    AdapterBuildContext, Attempt, AuthorizedExecution, BaseRef, ExecutionMode, FinalResultStatus,
    ProviderId, RunContext, Session, SessionEvent, TaskCategory, TaskId, TrackerId, TurnInput,
    TurnOutcome, Workflow, WorktreeManager, redact_and_bound,
};

use crate::evidence::strip_controls;
use symphony_trackers::LOCAL_TRACKER_ID;

pub const MAX_PLAN_STEPS: usize = 8;
const MAX_PLAN_TITLE_BYTES: usize = 200;
const MAX_PLAN_DESCRIPTION_BYTES: usize = 16 * 1024;
const MAX_REQUIREMENT_BYTES: usize = 16 * 1024;
const MAX_PLAN_RESPONSE_BYTES: usize = 64 * 1024;
const PLANNER_TIMEOUT: Duration = Duration::from_secs(180);

/// One proposed implementation step. `depends_on` holds zero-based step indices.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanStep {
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub depends_on: Vec<usize>,
}

/// A validated, topologically ordered plan proposal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub title: String,
    #[serde(default)]
    pub description: String,
    pub steps: Vec<PlanStep>,
}

/// Why a planner response cannot be used; the caller falls back to one task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanError(pub String);

impl std::fmt::Display for PlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "planner returned no usable plan: {}", self.0)
    }
}

impl std::error::Error for PlanError {}

/// Returns `true` when the idea is long enough or structured enough to deserve planning.
/// Short single-sentence ideas skip the provider call entirely.
pub fn should_plan(requirement: &str) -> bool {
    let words = requirement.split_whitespace().count();
    words >= 30 || requirement.lines().any(has_list_marker)
}

fn has_list_marker(line: &str) -> bool {
    let trimmed = line.trim_start();
    if trimmed.starts_with("- ")
        || trimmed.starts_with("* ")
        || trimmed.starts_with("+ ")
        || trimmed.starts_with("1.")
    {
        return true;
    }
    let digits = trimmed.chars().take_while(char::is_ascii_digit).count();
    digits > 0
        && trimmed[digits..]
            .strip_prefix(['.', ')'])
            .is_some_and(|rest| rest.starts_with(' '))
}

/// Parses, validates, topologically orders, and normalizes a raw plan response.
pub fn parse_plan(raw: &str) -> Result<Plan, PlanError> {
    let json = strip_code_fence(raw).trim();
    if json.is_empty() {
        return Err(PlanError("empty response".to_owned()));
    }
    if json.len() > MAX_PLAN_RESPONSE_BYTES {
        return Err(PlanError("response is too large".to_owned()));
    }
    let plan: Plan =
        serde_json::from_str(json).map_err(|err| PlanError(format!("invalid JSON: {err}")))?;
    normalize_plan(plan)
}

fn strip_code_fence(raw: &str) -> &str {
    let trimmed = raw.trim();
    let Some(rest) = trimmed.strip_prefix("```") else {
        return trimmed;
    };
    let Some(newline) = rest.find('\n') else {
        return trimmed;
    };
    let body = &rest[newline + 1..];
    body.strip_suffix("```").unwrap_or(body)
}

/// Validates step shape and dependencies, then returns a topologically ordered plan whose
/// final step transitively covers every other step.
pub fn normalize_plan(plan: Plan) -> Result<Plan, PlanError> {
    if plan.steps.len() < 2 {
        return Err(PlanError("plan must contain at least two steps".to_owned()));
    }
    if plan.steps.len() > MAX_PLAN_STEPS {
        return Err(PlanError(format!(
            "plan contains {} steps; maximum is {MAX_PLAN_STEPS}",
            plan.steps.len()
        )));
    }

    let title = bounded_title(&plan.title, "plan title")?;
    let description = bounded_description(&plan.description);
    let mut steps = Vec::with_capacity(plan.steps.len());
    for (index, step) in plan.steps.into_iter().enumerate() {
        let title = bounded_title(&step.title, &format!("step {index} title"))?;
        let description = bounded_description(&step.description);
        let mut seen = BTreeSet::new();
        let mut depends_on = Vec::with_capacity(step.depends_on.len());
        for dep in step.depends_on {
            if seen.insert(dep) {
                depends_on.push(dep);
            }
        }
        steps.push(PlanStep {
            title,
            description,
            depends_on,
        });
    }
    let step_count = steps.len();
    for (index, step) in steps.iter().enumerate() {
        for dep in &step.depends_on {
            if *dep >= step_count {
                return Err(PlanError(format!(
                    "step {index} depends on out-of-range step {dep}"
                )));
            }
            if *dep == index {
                return Err(PlanError(format!("step {index} depends on itself")));
            }
        }
    }

    let order = topological_order(&steps)?;
    let mut remap = HashMap::with_capacity(step_count);
    for (new_index, old_index) in order.iter().enumerate() {
        remap.insert(*old_index, new_index);
    }
    let mut reordered = Vec::with_capacity(step_count);
    for old_index in order {
        let mut step = steps[old_index].clone();
        step.depends_on = step
            .depends_on
            .iter()
            .map(|dep| remap[dep])
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        reordered.push(step);
    }

    // The final step must depend on every sink so exactly one HumanReview waits for all work.
    let mut has_dependent = vec![false; step_count];
    for step in &reordered {
        for dep in &step.depends_on {
            has_dependent[*dep] = true;
        }
    }
    let sinks: Vec<usize> = (0..step_count)
        .filter(|index| !has_dependent[*index])
        .collect();
    if let Some(target) = sinks.iter().copied().max() {
        let mut target_deps: BTreeSet<usize> =
            reordered[target].depends_on.iter().copied().collect();
        for sink in sinks {
            if sink != target {
                target_deps.insert(sink);
            }
        }
        reordered[target].depends_on = target_deps.into_iter().collect();
    }

    Ok(Plan {
        title,
        description,
        steps: reordered,
    })
}

/// Titles are single-line: every control character (ESC, CR, LF, ...) becomes a space.
fn bounded_title(raw: &str, field: &str) -> Result<String, PlanError> {
    let flat: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = flat.trim();
    if trimmed.is_empty() {
        return Err(PlanError(format!("{field} must not be empty")));
    }
    Ok(redact_and_bound(trimmed, MAX_PLAN_TITLE_BYTES))
}

/// Descriptions keep `\n` and `\t` but lose every other control character.
fn bounded_description(raw: &str) -> String {
    redact_and_bound(&strip_controls(raw), MAX_PLAN_DESCRIPTION_BYTES)
}

fn topological_order(steps: &[PlanStep]) -> Result<Vec<usize>, PlanError> {
    let mut indegree = vec![0usize; steps.len()];
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); steps.len()];
    for (index, step) in steps.iter().enumerate() {
        indegree[index] = step.depends_on.len();
        for dep in &step.depends_on {
            dependents[*dep].push(index);
        }
    }
    let mut ready = BinaryHeap::new();
    for (index, degree) in indegree.iter().enumerate() {
        if *degree == 0 {
            ready.push(std::cmp::Reverse(index));
        }
    }
    let mut order = Vec::with_capacity(steps.len());
    while let Some(std::cmp::Reverse(index)) = ready.pop() {
        order.push(index);
        for dependent in &dependents[index] {
            indegree[*dependent] -= 1;
            if indegree[*dependent] == 0 {
                ready.push(std::cmp::Reverse(*dependent));
            }
        }
    }
    if order.len() != steps.len() {
        return Err(PlanError("plan contains a dependency cycle".to_owned()));
    }
    Ok(order)
}

/// Stable digest of the idea a planned run was created from. Keyed replays compare it
/// without re-planning, because a second planner call may propose a different plan.
#[cfg(test)]
pub fn idea_digest(requirement: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"symphony-run-idea-v1\0");
    hasher.update(requirement.as_bytes());
    hasher
        .finalize()
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            use std::fmt::Write as _;
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

/// Stable digest of a keyed planned run including its run-level dispatch parameters.
/// Keyed replays with a changed `--priority`, `--label`, `--dep`, `--provider`,
/// `--category`, `--mode`, or `--review` produce a different digest and fail closed.
#[allow(clippy::too_many_arguments)]
pub fn run_plan_digest(
    requirement: &str,
    priority: Option<u8>,
    labels: &[String],
    deps: &[String],
    provider: Option<&ProviderId>,
    category: Option<&TaskCategory>,
    mode: Option<ExecutionMode>,
    review: bool,
) -> String {
    fn write_len_str(hasher: &mut Sha256, value: &str) {
        hasher.update((value.len() as u64).to_le_bytes());
        hasher.update(value.as_bytes());
    }
    fn write_opt_str(hasher: &mut Sha256, value: Option<&str>) {
        match value {
            Some(v) => {
                hasher.update([1]);
                write_len_str(hasher, v);
            }
            None => hasher.update([0]),
        }
    }
    fn normalized_list(values: &[String]) -> BTreeSet<String> {
        values.iter().map(|v| v.trim().to_owned()).collect()
    }

    let mut hasher = Sha256::new();
    hasher.update(b"symphony-run-plan-v2\0");
    write_len_str(&mut hasher, requirement);
    match priority {
        Some(p) => hasher.update([1, p]),
        None => hasher.update([0, 0]),
    }
    let norm_labels = normalized_list(labels);
    hasher.update((norm_labels.len() as u64).to_le_bytes());
    for label in &norm_labels {
        write_len_str(&mut hasher, label);
    }
    let norm_deps = normalized_list(deps);
    hasher.update((norm_deps.len() as u64).to_le_bytes());
    for dep in &norm_deps {
        write_len_str(&mut hasher, dep);
    }
    write_opt_str(&mut hasher, provider.map(ProviderId::as_str));
    write_opt_str(&mut hasher, category.map(TaskCategory::as_str));
    let mode_str = mode.map(|m| m.to_string());
    write_opt_str(&mut hasher, mode_str.as_deref());
    hasher.update([u8::from(review)]);

    hasher
        .finalize()
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            use std::fmt::Write as _;
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

/// Production plan source: one bounded, read-only agent turn in a disposable worktree.
pub struct AgentPlanSource {
    pub workflow: Workflow,
    pub repo_dir: PathBuf,
}

impl AgentPlanSource {
    pub async fn propose(&self, requirement: &str) -> Result<String, String> {
        let config = &self.workflow.config;
        let provider = config
            .effective_default_provider()
            .ok_or_else(|| "no default provider configured for planning".to_owned())?;
        let provider_config = config
            .provider(&provider)
            .ok_or_else(|| format!("provider `{provider}` is not configured"))?;
        if !provider_config.authorized {
            return Err(format!("provider `{provider}` is not authorized"));
        }
        let execution = AuthorizedExecution {
            provider: provider.clone(),
            account_class: provider_config.account_class.clone(),
            model: provider_config.model.clone(),
            effort: provider_config.effort,
            profile: provider_config.profile.clone(),
            approval_policy: provider_config.approval_policy.clone(),
        };

        let manager = WorktreeManager::new(&self.repo_dir, &config.workspace.root)
            .map_err(|err| err.to_string())?;
        let base = manager
            .resolve_base_ref(&config.workspace.base_ref)
            .map_err(|err| err.to_string())?;
        let task_id = TaskId::new(format!("planner-{}", uuid::Uuid::new_v4()))
            .ok_or_else(|| "failed to allocate planner task id".to_owned())?;
        let record = manager
            .prepare_worktree(&task_id, &BaseRef::CommitSha(base.clone()), None)
            .map_err(|err| err.to_string())?;

        // Same login resolution as the service's workers; no new provider path.
        let registry = crate::adapters::RegistryRoutePrecheck::new(
            crate::adapters::production_registry(),
            crate::service::codex_auth_file(|key| std::env::var_os(key)),
        );
        let result = self
            .run_session(
                &registry,
                provider,
                provider_config.clone(),
                execution,
                &record,
                requirement,
            )
            .await;
        if let Err(err) = manager.remove_worktree_and_branch(&record) {
            tracing::warn!(error = %err, "failed to remove planner worktree and branch");
        }
        result
    }

    async fn run_session(
        &self,
        registry: &crate::adapters::RegistryRoutePrecheck,
        provider: symphony_core::ProviderId,
        provider_config: symphony_core::ProviderConfig,
        execution: AuthorizedExecution,
        record: &symphony_core::WorktreeRecord,
        requirement: &str,
    ) -> Result<String, String> {
        let agent = registry
            .build_agent(AdapterBuildContext {
                provider_id: provider,
                provider_config,
                auth_file: None,
                worktree: Some((
                    WorktreeManager::new(&self.repo_dir, &self.workflow.config.workspace.root)
                        .map_err(|err| err.to_string())?,
                    record.clone(),
                )),
            })
            .map_err(|err| err.to_string())?;
        let run_ctx = RunContext {
            tracker_id: TrackerId::new(LOCAL_TRACKER_ID).expect("local tracker id"),
            task_id: record.task_id.clone(),
            identifier: record.task_id.as_str().to_owned(),
            generation: 1,
            attempt: Attempt::First,
            worktree_path: record.worktree_path.clone(),
            base_commit: Some(record.base_commit.clone()),
            workflow_digest: self.workflow.digest.clone(),
            execution,
            read_only: true,
            native_approval: None,
        };
        let mut session = tokio::time::timeout(PLANNER_TIMEOUT, agent.open(run_ctx))
            .await
            .map_err(|_| "planner session startup timed out".to_owned())?
            .map_err(|err| err.to_string())?;
        let result = drive_session(session.as_mut(), requirement, PLANNER_TIMEOUT).await;
        let close = tokio::time::timeout(Duration::from_secs(10), session.close()).await;
        if !matches!(close, Ok(Ok(()))) {
            return Err("planner session teardown was not confirmed".to_owned());
        }
        result
    }
}

/// Drives the single planner turn under ONE deadline covering startup and every event, so
/// a chatty agent cannot extend it. Approvals are declined natively (as in Auto mode); an
/// input request or an unsupported decline ends planning and the caller falls back.
async fn drive_session(
    session: &mut dyn Session,
    requirement: &str,
    limit: Duration,
) -> Result<String, String> {
    let deadline = tokio::time::Instant::now() + limit;
    let timed_out = || "planner turn timed out".to_owned();
    let first = tokio::time::timeout_at(deadline, session.next_event())
        .await
        .map_err(|_| timed_out())?
        .ok_or_else(|| "planner session closed before startup".to_owned())?;
    if !matches!(first, SessionEvent::ThreadStarted { .. }) {
        return Err("planner session did not confirm startup".to_owned());
    }
    tokio::time::timeout_at(
        deadline,
        session.start_turn(TurnInput::Initial {
            prompt: planner_prompt(requirement),
            controller_feedback: None,
        }),
    )
    .await
    .map_err(|_| timed_out())?
    .map_err(|err| err.to_string())?;

    loop {
        let event = tokio::time::timeout_at(deadline, session.next_event())
            .await
            .map_err(|_| timed_out())?
            .ok_or_else(|| "planner session closed before turn completion".to_owned())?;
        match event {
            SessionEvent::TurnCompleted { outcome, .. } => {
                return match outcome {
                    TurnOutcome::Completed { final_result }
                        if final_result.status == FinalResultStatus::ReadyForReview =>
                    {
                        Ok(final_result.summary)
                    }
                    TurnOutcome::Completed { final_result } => {
                        Err(format!("planner returned status {:?}", final_result.status))
                    }
                    TurnOutcome::Interrupted { reason } => {
                        Err(format!("planner turn interrupted: {reason}"))
                    }
                    TurnOutcome::Failed { error } => Err(format!("planner turn failed: {error}")),
                };
            }
            SessionEvent::TransportFailed { error } => {
                return Err(format!("planner transport failed: {error}"));
            }
            SessionEvent::ApprovalRequested { request_id, .. } => {
                tokio::time::timeout_at(deadline, session.decline_approval(request_id))
                    .await
                    .map_err(|_| timed_out())?
                    .map_err(|err| format!("planner approval decline failed: {err}"))?;
            }
            SessionEvent::InputRequested { .. } => {
                return Err("planner requested human input".to_owned());
            }
            _ => {}
        }
    }
}

fn planner_prompt(requirement: &str) -> String {
    let requirement = redact_and_bound(requirement, MAX_REQUIREMENT_BYTES);
    format!(
        r#"You are a planning controller. Decompose the user's idea into at most {MAX_PLAN_STEPS} implementation steps.

Reply with exactly one JSON object and no markdown fences. The object must have this shape:
{{"status":"ready_for_review","summary":"<PLAN_JSON>"}}

<PLAN_JSON> is a JSON string (escaped inside summary) with this shape:
{{"title":"short plan title","description":"shared context","steps":[{{"title":"short step title","description":"self-contained instructions","depends_on":[0]}}]}}

Rules:
- `depends_on` holds zero-based indices of earlier steps. Use [] for independent steps.
- Steps that do not depend on each other run in parallel; prefer independent steps when possible.
- Parallel steps (steps without a dependency path between them) are merged automatically with Git; they MUST modify disjoint files (for example, separate modules or files). Each step also runs the test suite on its own branch before merging, so if two steps must both edit a shared registration or manifest file (such as `src/lib.rs`, `mod.rs`, `index.ts`, `Cargo.toml`, `package.json`, or `__init__.py`) to compile or run their tests, make one depend on the other (or set up shared scaffolding in an earlier root step, or keep parallel steps to genuinely independent files such as separate integration tests, examples, binaries, docs, or independent workspace crates).
- The last step must depend (directly or transitively) on all other steps.
- Keep top-level `description` to short background context only. Put actionable requirements only in the step that owns them, and scope each step strictly to its own work.
- Each description must be self-contained: state the files or behavior to change and the expected result.
- Do not merge, push, or ask questions. Plan only.

User idea:
{requirement}"#
    )
}

/// Parses a planner response, mapping any failure to `None` for single-task fallback.
pub fn plan_or_none(raw: Result<String, String>) -> Option<Plan> {
    let result = raw.and_then(|text| parse_plan(&text).map_err(|err| err.to_string()));
    match result {
        Ok(plan) => Some(plan),
        Err(err) => {
            eprintln!(
                "planning skipped: {}; creating one task",
                redact_and_bound(&strip_controls(&err), 512)
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(title: &str, deps: &[usize]) -> PlanStep {
        PlanStep {
            title: title.to_owned(),
            description: format!("do {title}"),
            depends_on: deps.to_vec(),
        }
    }

    #[test]
    fn short_single_sentence_ideas_skip_planning() {
        assert!(!should_plan("Add a logout button to the settings page"));
        assert!(should_plan(
            "Add a logout button\n- clear the session\n- redirect to login"
        ));
        assert!(should_plan("word ".repeat(30).as_str()));
        assert!(should_plan("1. first step\n2. second step"));
    }

    #[test]
    fn parses_fenced_plan_and_remaps_topological_order() {
        let raw = r#"```json
{"title":"Ship it","description":"shared","steps":[
  {"title":"third","description":"","depends_on":[1]},
  {"title":"first","description":"","depends_on":[]},
  {"title":"second","description":"","depends_on":[1]}
]}
```"#;
        let plan = parse_plan(raw).expect("valid plan");
        assert_eq!(
            plan.steps
                .iter()
                .map(|s| s.title.as_str())
                .collect::<Vec<_>>(),
            vec!["first", "third", "second"]
        );
        assert_eq!(plan.steps[1].depends_on, vec![0]);
        // The highest-index sink absorbs every other sink so one final review covers all work.
        assert_eq!(plan.steps[2].depends_on, vec![0, 1]);
    }

    #[test]
    fn final_step_depends_on_every_sink() {
        let plan = normalize_plan(Plan {
            title: "Parallel".to_owned(),
            description: String::new(),
            steps: vec![step("a", &[]), step("b", &[]), step("c", &[])],
        })
        .expect("valid plan");
        assert_eq!(plan.steps[2].depends_on, vec![0, 1]);
        assert!(plan.steps[0].depends_on.is_empty());
        assert!(plan.steps[1].depends_on.is_empty());
    }

    #[test]
    fn rejects_cycles_out_of_range_and_oversized_plans() {
        let cycle = normalize_plan(Plan {
            title: "cycle".to_owned(),
            description: String::new(),
            steps: vec![step("a", &[1]), step("b", &[0])],
        });
        assert!(matches!(cycle, Err(PlanError(msg)) if msg.contains("cycle")));

        let out_of_range = normalize_plan(Plan {
            title: "range".to_owned(),
            description: String::new(),
            steps: vec![step("a", &[]), step("b", &[2])],
        });
        assert!(matches!(out_of_range, Err(PlanError(_))));

        let too_many = normalize_plan(Plan {
            title: "many".to_owned(),
            description: String::new(),
            steps: (0..=MAX_PLAN_STEPS)
                .map(|i| step(&format!("s{i}"), &[]))
                .collect(),
        });
        assert!(matches!(too_many, Err(PlanError(msg)) if msg.contains("maximum")));
    }

    #[test]
    fn empty_titles_and_bad_json_fall_back() {
        let empty_title = normalize_plan(Plan {
            title: "x".to_owned(),
            description: String::new(),
            steps: vec![step("", &[]), step("b", &[])],
        });
        assert!(empty_title.is_err());
        assert!(parse_plan("not json").is_err());
        assert!(plan_or_none(Err("provider down".to_owned())).is_none());
    }

    #[test]
    fn idea_digest_is_stable_and_idea_sensitive() {
        assert_eq!(idea_digest("ship it"), idea_digest("ship it"));
        assert_ne!(idea_digest("ship it"), idea_digest("ship it now"));
    }

    #[test]
    fn planner_prompt_requires_disjoint_parallel_files_and_step_scoping() {
        let prompt = planner_prompt("Add sub and mul modules");
        assert!(
            prompt.contains("disjoint files"),
            "prompt must require disjoint files for parallel steps: {prompt}"
        );
        assert!(
            prompt.contains("shared registration or manifest file"),
            "prompt must warn about shared registration/manifest files: {prompt}"
        );
        assert!(
            prompt.contains("short background context only"),
            "prompt must restrict top-level description to background: {prompt}"
        );
    }

    #[test]
    fn run_plan_digest_detects_option_changes_and_ignores_label_dep_order() {
        let provider_a = ProviderId::new("codex").unwrap();
        let provider_b = ProviderId::new("claude").unwrap();
        let category_a = TaskCategory::new("docs").unwrap();
        let category_b = TaskCategory::new("code").unwrap();

        let base = run_plan_digest(
            "ship it",
            Some(2),
            &["b".to_owned(), " a ".to_owned(), "a".to_owned()],
            &["SYM-2".to_owned(), "SYM-1".to_owned()],
            Some(&provider_a),
            Some(&category_a),
            Some(ExecutionMode::Auto),
            false,
        );
        // Reordered / whitespace-padded / duplicate labels and deps normalize identically.
        let reordered = run_plan_digest(
            "ship it",
            Some(2),
            &["a".to_owned(), "b".to_owned()],
            &[" SYM-1 ".to_owned(), "SYM-2".to_owned(), "SYM-1".to_owned()],
            Some(&provider_a),
            Some(&category_a),
            Some(ExecutionMode::Auto),
            false,
        );
        assert_eq!(base, reordered);

        assert_ne!(
            base,
            run_plan_digest(
                "ship it now",
                Some(2),
                &["a".to_owned(), "b".to_owned()],
                &["SYM-1".to_owned(), "SYM-2".to_owned()],
                Some(&provider_a),
                Some(&category_a),
                Some(ExecutionMode::Auto),
                false,
            )
        );
        assert_ne!(
            base,
            run_plan_digest(
                "ship it",
                Some(1),
                &["a".to_owned(), "b".to_owned()],
                &["SYM-1".to_owned(), "SYM-2".to_owned()],
                Some(&provider_a),
                Some(&category_a),
                Some(ExecutionMode::Auto),
                false,
            )
        );
        assert_ne!(
            base,
            run_plan_digest(
                "ship it",
                Some(2),
                &["a".to_owned(), "c".to_owned()],
                &["SYM-1".to_owned(), "SYM-2".to_owned()],
                Some(&provider_a),
                Some(&category_a),
                Some(ExecutionMode::Auto),
                false,
            )
        );
        assert_ne!(
            base,
            run_plan_digest(
                "ship it",
                Some(2),
                &["a".to_owned(), "b".to_owned()],
                &["SYM-1".to_owned(), "SYM-3".to_owned()],
                Some(&provider_a),
                Some(&category_a),
                Some(ExecutionMode::Auto),
                false,
            )
        );
        assert_ne!(
            base,
            run_plan_digest(
                "ship it",
                Some(2),
                &["a".to_owned(), "b".to_owned()],
                &["SYM-1".to_owned(), "SYM-2".to_owned()],
                Some(&provider_b),
                Some(&category_a),
                Some(ExecutionMode::Auto),
                false,
            )
        );
        assert_ne!(
            base,
            run_plan_digest(
                "ship it",
                Some(2),
                &["a".to_owned(), "b".to_owned()],
                &["SYM-1".to_owned(), "SYM-2".to_owned()],
                Some(&provider_a),
                Some(&category_b),
                Some(ExecutionMode::Auto),
                false,
            )
        );
        assert_ne!(
            base,
            run_plan_digest(
                "ship it",
                Some(2),
                &["a".to_owned(), "b".to_owned()],
                &["SYM-1".to_owned(), "SYM-2".to_owned()],
                Some(&provider_a),
                Some(&category_a),
                Some(ExecutionMode::Supervised),
                false,
            )
        );
        assert_ne!(
            base,
            run_plan_digest(
                "ship it",
                Some(2),
                &["a".to_owned(), "b".to_owned()],
                &["SYM-1".to_owned(), "SYM-2".to_owned()],
                Some(&provider_a),
                Some(&category_a),
                Some(ExecutionMode::Auto),
                true,
            )
        );
    }

    #[test]
    fn control_characters_are_stripped_from_planner_output() {
        let raw = r#"{"title":"Plan\u001b[31m red","description":"shared\r\nline\tTab\u001b]0;x\u0007",
          "steps":[
            {"title":"\u001b[2Jone\rtwo","description":"a\u001bb\r\nc","depends_on":[]},
            {"title":"  \r\n\u001b  ","description":"","depends_on":[0]}
          ]}"#;
        // A title made only of control characters and spaces is empty after cleanup.
        assert!(parse_plan(raw).is_err());

        let raw = raw.replace(r#""  \r\n\u001b  ""#, r#""second\u001bstep""#);
        let plan = parse_plan(&raw).expect("valid plan");
        assert_eq!(plan.title, "Plan [31m red");
        assert_eq!(plan.description, "shared\nline\tTab]0;x");
        assert_eq!(plan.steps[0].title, "[2Jone two");
        assert_eq!(plan.steps[0].description, "ab\nc");
        assert_eq!(plan.steps[1].title, "second step");
        for text in [&plan.title, &plan.description, &plan.steps[0].title] {
            assert!(!text.contains(['\u{1b}', '\r', '\u{7}']), "{text:?}");
        }
    }

    /// Scripted session: replays `events`, then stays silent (pending) forever.
    struct ScriptedSession {
        events: std::collections::VecDeque<(Duration, SessionEvent)>,
        decline: Result<(), ()>,
        declined: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl Session for ScriptedSession {
        fn session_id(&self) -> &str {
            "scripted"
        }
        fn generation(&self) -> u64 {
            1
        }
        fn start_turn<'a>(
            &'a mut self,
            _input: TurnInput,
        ) -> symphony_core::BoxFuture<'a, Result<String, symphony_core::AgentError>> {
            Box::pin(async { Ok("turn-1".to_owned()) })
        }
        fn next_event<'a>(&'a mut self) -> symphony_core::BoxFuture<'a, Option<SessionEvent>> {
            Box::pin(async move {
                match self.events.pop_front() {
                    Some((delay, event)) => {
                        tokio::time::sleep(delay).await;
                        Some(event)
                    }
                    None => std::future::pending().await,
                }
            })
        }
        fn interrupt<'a>(
            &'a mut self,
        ) -> symphony_core::BoxFuture<'a, Result<(), symphony_core::AgentError>> {
            Box::pin(async { Ok(()) })
        }
        fn close<'a>(
            self: Box<Self>,
        ) -> symphony_core::BoxFuture<'a, Result<(), symphony_core::AgentError>> {
            Box::pin(async { Ok(()) })
        }
        fn decline_approval<'a>(
            &'a mut self,
            request_id: String,
        ) -> symphony_core::BoxFuture<'a, Result<(), symphony_core::AgentError>> {
            self.declined.lock().unwrap().push(request_id);
            let result = self.decline;
            Box::pin(async move {
                result.map_err(|()| symphony_core::AgentError::Unsupported {
                    message: "no native decline".to_owned(),
                })
            })
        }
    }

    fn scripted(events: Vec<(u64, SessionEvent)>, decline: Result<(), ()>) -> ScriptedSession {
        let mut all = vec![(
            0,
            SessionEvent::ThreadStarted {
                thread_id: "t".to_owned(),
            },
        )];
        all.extend(events);
        ScriptedSession {
            events: all
                .into_iter()
                .map(|(ms, e)| (Duration::from_millis(ms), e))
                .collect(),
            decline,
            declined: Default::default(),
        }
    }

    fn delta() -> SessionEvent {
        SessionEvent::OutputDelta {
            text: "thinking".to_owned(),
        }
    }

    fn completed(summary: &str) -> SessionEvent {
        SessionEvent::TurnCompleted {
            thread_id: "t".to_owned(),
            turn_id: "turn-1".to_owned(),
            outcome: TurnOutcome::Completed {
                final_result: symphony_core::FinalResult {
                    status: FinalResultStatus::ReadyForReview,
                    summary: summary.to_owned(),
                },
            },
        }
    }

    #[tokio::test(start_paused = true)]
    async fn chatty_planner_hits_one_turn_deadline() {
        // Every event arrives well inside the limit, but the turn as a whole does not.
        let events = (0..100).map(|_| (40, delta())).collect();
        let mut session = scripted(events, Ok(()));
        let started = tokio::time::Instant::now();
        let err = drive_session(&mut session, "idea", Duration::from_millis(100))
            .await
            .expect_err("turn deadline must fire");
        assert_eq!(err, "planner turn timed out");
        assert!(started.elapsed() < Duration::from_millis(200));
        assert!(plan_or_none(Err(err)).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn planner_declines_approvals_natively_and_continues() {
        let approval = SessionEvent::ApprovalRequested {
            request_id: "req-1".to_owned(),
            detail: "run rm".to_owned(),
            fingerprint: None,
        };
        let mut session = scripted(vec![(0, approval), (0, completed("{}"))], Ok(()));
        let declined = session.declined.clone();
        let summary = drive_session(&mut session, "idea", PLANNER_TIMEOUT)
            .await
            .expect("decline keeps the turn running");
        assert_eq!(summary, "{}");
        assert_eq!(*declined.lock().unwrap(), vec!["req-1".to_owned()]);

        let approval = SessionEvent::ApprovalRequested {
            request_id: "req-2".to_owned(),
            detail: "run rm".to_owned(),
            fingerprint: None,
        };
        let mut session = scripted(vec![(0, approval), (0, completed("{}"))], Err(()));
        let err = drive_session(&mut session, "idea", PLANNER_TIMEOUT)
            .await
            .expect_err("unsupported decline falls back");
        assert!(err.contains("approval decline failed"), "{err}");
    }

    #[tokio::test(start_paused = true)]
    async fn planner_input_request_falls_back_immediately() {
        let input = SessionEvent::InputRequested {
            request_id: "q".to_owned(),
            detail: "which file?".to_owned(),
        };
        let mut session = scripted(vec![(0, input), (0, completed("{}"))], Ok(()));
        let err = drive_session(&mut session, "idea", PLANNER_TIMEOUT)
            .await
            .expect_err("input request falls back");
        assert_eq!(err, "planner requested human input");
    }
}
