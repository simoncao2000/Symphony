//! The detail card and the usage view for one task.

use chrono::Utc;
use ratatui::{
    style::Style,
    text::{Line, Span},
};
use symphony_core::{InteractionRequestKind, JournalState, RouteIneligibleKind};

use super::theme::{Theme, duration, thousands, tilde};
use crate::views::{BudgetCeilingView, StatusView, TaskView, UsageSummaryView};

/// Share of a budget at which it turns yellow.
const NEAR_LIMIT_PERCENT: u64 = 80;

/// What the operator must do for this task, if anything. The most important line.
pub(super) fn needs_you(view: &TaskView, theme: Theme) -> Option<Line<'static>> {
    let journal = view.journal.as_ref();
    let id = &view.task.identifier;
    let (text, style) = match view.journal_state {
        JournalState::AwaitingHuman => {
            let text = match journal.and_then(|journal| journal.pending_request.as_ref()) {
                Some(request) => {
                    let ask = match request.kind {
                        InteractionRequestKind::Approval => "Approval needed",
                        InteractionRequestKind::Input => "Answer needed",
                        InteractionRequestKind::HumanTurn => "Your turn",
                    };
                    format!("{ask}: {}", request.summary)
                }
                None => "Waiting for your input".to_owned(),
            };
            (text, theme.warning())
        }
        JournalState::HumanReview => (
            format!("Ready for review — `symphony task done {id}`"),
            theme.warning(),
        ),
        JournalState::Blocked => {
            let reason = journal.and_then(|journal| journal.block_reason.as_deref());
            (
                reason.map_or_else(|| "Blocked".to_owned(), |r| format!("Blocked: {r}")),
                theme.error(),
            )
        }
        JournalState::BudgetExhausted => {
            let reason = view
                .exhausted_limits
                .first()
                .map(|limit| limit.reason.as_str());
            (
                reason.map_or_else(
                    || "Budget exhausted".to_owned(),
                    |r| format!("Budget exhausted: {r}"),
                ),
                theme.error(),
            )
        }
        _ => return None,
    };
    Some(Line::styled(
        text,
        style.add_modifier(ratatui::style::Modifier::BOLD),
    ))
}

fn label(theme: Theme, text: &'static str) -> Span<'static> {
    Span::styled(text, theme.dim())
}

/// The readable card behind `enter` / `space d`. Internals stay in `symphony task show`.
pub(super) fn card(
    view: &TaskView,
    status: Option<&StatusView>,
    theme: Theme,
) -> Vec<Line<'static>> {
    let task = &view.task;
    let journal = view.journal.as_ref();
    let mut lines = vec![Line::styled(task.title.clone(), theme.bold())];

    let mut badge = vec![
        Span::styled(
            format!(" {} ", view.journal_state),
            theme.badge(view.journal_state),
        ),
        Span::raw(" "),
        Span::styled(task.identifier.clone(), theme.id()),
    ];
    if let Some(priority) = task.priority {
        badge.push(Span::styled(format!("  P{priority}"), theme.dim()));
    }
    if let Some(journal) = journal {
        badge.push(Span::styled(
            format!("  {}", journal.effective_mode),
            theme.dim(),
        ));
    }
    if let Some(provider) = provider(view) {
        badge.push(Span::styled(format!("  {provider}"), theme.dim()));
    }
    lines.push(Line::from(badge));
    if let Some(needs) = needs_you(view, theme) {
        lines.push(needs);
    }
    lines.push(Line::default());

    if let Some(chain) = task.chain {
        let mut step = vec![
            label(theme, "Step "),
            Span::styled(format!("{}/{}", chain.index, chain.count), theme.number()),
        ];
        if !task.dependencies.is_empty() {
            step.push(label(theme, "  depends on "));
            step.push(Span::styled(dependency_list(view), theme.id()));
        }
        lines.push(Line::from(step));
    } else if !task.dependencies.is_empty() {
        lines.push(Line::from(vec![
            label(theme, "Depends on "),
            Span::styled(dependency_list(view), theme.id()),
        ]));
    }
    if let Some(journal) = journal {
        let mut summary = tokens(&UsageSummaryView::from(journal.usage), theme);
        summary.push(label(theme, "  ·  "));
        summary.push(Span::styled(
            journal.task_turns_used.to_string(),
            theme.number(),
        ));
        let turns = if journal.task_turns_used == 1 {
            " turn"
        } else {
            " turns"
        };
        summary.push(label(theme, turns));
        summary.push(label(theme, "  ·  "));
        summary.push(Span::styled(
            duration(journal.active_execution_ms / 1000),
            theme.number(),
        ));
        summary.push(label(theme, " active"));
        lines.push(Line::from(summary));
        if let Some(path) = &journal.worktree_path {
            lines.push(Line::from(vec![
                label(theme, "Worktree "),
                Span::styled(tilde(path), theme.id()),
            ]));
        }
        // The needs-you line already carries a blocked task's reason.
        if let Some(reason) = journal
            .block_reason
            .as_ref()
            .filter(|_| view.journal_state != JournalState::Blocked)
        {
            lines.push(Line::styled(format!("Blocked: {reason}"), theme.error()));
        }
    }
    lines.extend(routing_lines(view, status, theme));
    if let Some(handoff) = view.review.as_ref().and_then(|review| review.handoff()) {
        lines.push(Line::default());
        lines.push(Line::styled("Handoff", theme.bold()));
        lines.extend(handoff.lines().map(|line| Line::raw(line.to_owned())));
    }
    if let Some(description) = &task.description {
        lines.push(Line::default());
        lines.push(Line::styled("Description", theme.bold()));
        lines.extend(description.lines().map(|line| Line::raw(line.to_owned())));
    }
    lines
}

/// The usage view behind `space u`: tokens, budgets, and routing trouble.
pub(super) fn usage(
    view: &TaskView,
    status: Option<&StatusView>,
    theme: Theme,
) -> Vec<Line<'static>> {
    let mut lines = vec![Line::from(vec![
        Span::styled(view.task.identifier.clone(), theme.id()),
        Span::raw(" "),
        Span::styled(view.task.title.clone(), theme.bold()),
    ])];
    lines.push(Line::default());
    match view.journal.as_ref() {
        Some(journal) => {
            let usage = UsageSummaryView::from(journal.usage);
            let mut total = vec![label(theme, "Tokens  ")];
            total.push(Span::styled(
                thousands(usage.known_total_tokens),
                theme.number(),
            ));
            if usage.has_unknown_usage {
                total.push(label(theme, " + unknown"));
            }
            total.push(label(theme, "  in "));
            total.push(Span::styled(
                thousands(usage.known_input_tokens),
                theme.number(),
            ));
            total.push(label(theme, "  out "));
            total.push(Span::styled(
                thousands(usage.known_output_tokens),
                theme.number(),
            ));
            lines.push(Line::from(total));
        }
        None => lines.push(Line::styled("No usage recorded yet", theme.dim())),
    }
    lines.extend(breakdown_lines(view, theme));
    if !view.budgets.is_empty() {
        let mut budgets = vec![label(theme, "Budgets ")];
        for (index, ceiling) in view.budgets.iter().enumerate() {
            if index > 0 {
                budgets.push(label(theme, "  ·  "));
            }
            budgets.extend(budget(ceiling, theme));
        }
        lines.push(Line::from(budgets));
    }
    for limit in &view.exhausted_limits {
        let style = if limit.enforcement.to_string() == "advisory" {
            theme.warning()
        } else {
            theme.error()
        };
        lines.push(Line::styled(
            format!("{} ({}): {}", limit.kind, limit.enforcement, limit.reason),
            style,
        ));
    }
    let routing = routing_lines(view, status, theme);
    if !routing.is_empty() {
        lines.push(Line::default());
        lines.extend(routing);
    }
    lines
}

fn provider(view: &TaskView) -> Option<String> {
    view.route
        .as_ref()
        .and_then(|route| route.provider.as_ref())
        .or(view.task.provider.as_ref())
        .map(ToString::to_string)
}

fn dependency_list(view: &TaskView) -> String {
    view.task
        .dependencies
        .iter()
        .map(|dependency| dependency.identifier.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

/// `68,387 tokens`, with unknown usage reported as unknown rather than zero.
fn tokens(usage: &UsageSummaryView, theme: Theme) -> Vec<Span<'static>> {
    match (usage.known_total_tokens, usage.has_unknown_usage) {
        (0, true) => vec![label(theme, "tokens unknown")],
        (total, unknown) => vec![
            Span::styled(
                format!("{}{}", thousands(total), if unknown { "+" } else { "" }),
                theme.number(),
            ),
            label(theme, " tokens"),
        ],
    }
}

/// At most two lines: a stage or provider split, then the chain total.
fn breakdown_lines(view: &TaskView, theme: Theme) -> Vec<Line<'static>> {
    let split = |name: &'static str, parts: Vec<(String, u64)>| {
        let mut spans = vec![label(theme, name)];
        for (index, (part, total)) in parts.into_iter().enumerate() {
            if index > 0 {
                spans.push(label(theme, "  ·  "));
            }
            spans.push(Span::raw(format!("{part} ")));
            spans.push(Span::styled(thousands(total), theme.number()));
        }
        Line::from(spans)
    };
    let stages = (view.stage_usage.len() > 1).then(|| {
        let parts = view.stage_usage.iter();
        split(
            "Stages  ",
            parts
                .map(|entry| (entry.stage.to_string(), entry.usage.known_total_tokens))
                .collect(),
        )
    });
    let providers = (view.provider_usage.len() > 1).then(|| {
        let parts = view.provider_usage.iter();
        split(
            "By provider  ",
            parts
                .map(|entry| (entry.provider.to_string(), entry.usage.known_total_tokens))
                .collect(),
        )
    });
    let chain = view.chain_usage.as_ref().map(|chain| {
        let mut spans = vec![label(theme, "Chain   ")];
        spans.extend(tokens(&chain.usage, theme));
        spans.push(label(theme, " across "));
        spans.push(Span::styled(chain.task_count.to_string(), theme.number()));
        spans.push(label(theme, " steps"));
        Line::from(spans)
    });
    [stages, providers, chain]
        .into_iter()
        .flatten()
        .take(2)
        .collect()
}

/// `turns 1/100`, yellow from 80% and red once exhausted.
fn budget(ceiling: &BudgetCeilingView, theme: Theme) -> Vec<Span<'static>> {
    let (name, render): (&str, fn(u64) -> String) = match ceiling.name.as_str() {
        "task_turns" => ("turns", |value| value.to_string()),
        "task_execution_time" => ("time", duration),
        "advisory_token_budget" => ("tokens", thousands),
        _ => (ceiling.name.as_str(), |value| value.to_string()),
    };
    let limit = ceiling
        .limit
        .map(|limit| limit + ceiling.extra_allowance.unwrap_or(0));
    let style = match (ceiling.used, limit) {
        (Some(used), Some(limit)) if used >= limit => theme.error(),
        (Some(used), Some(limit)) if used * 100 >= limit * NEAR_LIMIT_PERCENT => theme.warning(),
        _ => Style::new(),
    };
    let value = match (ceiling.used, limit) {
        (Some(used), Some(limit)) => format!("{}/{}", render(used), render(limit)),
        (Some(used), None) => render(used),
        (None, Some(limit)) => format!("-/{}", render(limit)),
        (None, None) => "unset".to_owned(),
    };
    let mut spans = vec![
        Span::styled(format!("{name} "), theme.dim()),
        Span::styled(value, style),
    ];
    if ceiling.enforcement.to_string() == "advisory" {
        spans.push(Span::styled(" (advisory)", theme.dim()));
    }
    spans
}

/// The latest provider fallback and any quota cooldown that holds this task back.
fn routing_lines(view: &TaskView, status: Option<&StatusView>, theme: Theme) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    if let Some(decision) = view.fallback_decisions.last() {
        let line = match (&decision.chosen_route, decision.exhausted) {
            (_, true) => Line::styled(
                format!(
                    "No fallback left after {}: {}",
                    decision.primary_provider,
                    decision
                        .stop_reason
                        .as_deref()
                        .unwrap_or(&decision.trigger_reason)
                ),
                theme.error(),
            ),
            (Some(route), false) => Line::styled(
                format!(
                    "Fell back from {} to {}: {}",
                    decision.primary_provider, route.provider, decision.trigger_reason
                ),
                theme.warning(),
            ),
            (None, false) => Line::styled(
                format!(
                    "Fallback pending from {}: {}",
                    decision.primary_provider, decision.trigger_reason
                ),
                theme.warning(),
            ),
        };
        lines.push(line);
    }
    let provider = provider(view);
    let cooldowns = status
        .map(|status| status.active_quota_cooldowns.as_slice())
        .unwrap_or_default();
    for cooldown in cooldowns
        .iter()
        .filter(|cooldown| Some(cooldown.source_provider.to_string()) == provider)
    {
        let reset = cooldown
            .reset_at
            .map(|at| (at - Utc::now()).num_seconds().max(0))
            .map_or_else(String::new, |secs| {
                format!(", resets in {}", duration(secs.unsigned_abs()))
            });
        lines.push(Line::styled(
            format!(
                "Cooling down: {}{reset} ({})",
                cooldown.source_provider, cooldown.reason
            ),
            theme.warning(),
        ));
    }
    if lines.is_empty()
        && let Some(route) = view.route.as_ref().filter(|route| {
            matches!(
                route.ineligible_kind,
                Some(RouteIneligibleKind::QuotaCooldown | RouteIneligibleKind::RateLimited)
            )
        })
    {
        lines.push(Line::styled(
            format!(
                "Cooling down: {}",
                route
                    .reason
                    .as_deref()
                    .unwrap_or("provider is rate limited")
            ),
            theme.warning(),
        ));
    }
    lines
}
