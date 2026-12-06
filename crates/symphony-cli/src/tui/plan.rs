//! The plan view: the selected run's steps and who depends on whom.

use std::collections::BTreeSet;

use ratatui::text::{Line, Span};
use symphony_core::TaskId;

use super::theme::Theme;
use crate::views::TaskView;

/// The plan the selected task belongs to, in step order. Empty when it is not a plan step.
///
/// Steps carry no shared plan key in the view, so a plan is the set of chained tasks with
/// the same step count that the selected one reaches through dependency links.
pub(super) fn steps<'a>(tasks: &'a [TaskView], selected: Option<&TaskId>) -> Vec<&'a TaskView> {
    let Some(start) = tasks.iter().find(|view| Some(&view.task.id) == selected) else {
        return Vec::new();
    };
    let Some(count) = start.task.chain.map(|chain| chain.count) else {
        return Vec::new();
    };
    let members: Vec<&TaskView> = tasks
        .iter()
        .filter(|view| view.task.chain.is_some_and(|chain| chain.count == count))
        .collect();
    let linked = |a: &TaskView, b: &TaskView| {
        a.task.dependencies.iter().any(|dep| dep.id == b.task.id)
            || b.task.dependencies.iter().any(|dep| dep.id == a.task.id)
    };
    let mut reached = BTreeSet::from([start.task.id.to_string()]);
    let mut frontier = vec![start];
    while let Some(current) = frontier.pop() {
        for member in &members {
            if !reached.contains(&member.task.id.to_string()) && linked(current, member) {
                reached.insert(member.task.id.to_string());
                frontier.push(member);
            }
        }
    }
    let mut plan: Vec<&TaskView> = members
        .into_iter()
        .filter(|view| reached.contains(&view.task.id.to_string()))
        .collect();
    plan.sort_by_key(|view| view.task.chain.map(|chain| chain.index));
    plan
}

/// The selected step is expanded with its handoff.
pub(super) fn lines(
    tasks: &[TaskView],
    detail: Option<&TaskView>,
    selected: Option<&TaskId>,
    theme: Theme,
) -> Vec<Line<'static>> {
    let plan = steps(tasks, selected);
    if plan.is_empty() {
        let id = tasks
            .iter()
            .find(|view| Some(&view.task.id) == selected)
            .map_or_else(String::new, |view| view.task.identifier.clone());
        return vec![Line::styled(
            format!("{id} is not part of a plan. Plans come from `symphony run`."),
            theme.dim(),
        )];
    }
    let mut lines = vec![Line::styled(format!("{} steps", plan.len()), theme.dim())];
    for (index, view) in plan.iter().enumerate() {
        let last = index + 1 == plan.len();
        let is_selected = Some(&view.task.id) == selected;
        let branch = if last { "└─ " } else { "├─ " };
        let rail = if last { "   " } else { "│  " };
        let step = view.task.chain.map_or_else(String::new, |chain| {
            format!("{}/{}", chain.index, chain.count)
        });
        let row = Line::from(vec![
            Span::styled(branch, theme.dim()),
            Span::styled("• ", theme.dot(view.journal_state)),
            Span::styled(format!("{:<8}", view.task.identifier), theme.id()),
            Span::styled(format!("{step:<5}"), theme.number()),
            Span::styled(
                view.task.title.clone(),
                if is_selected {
                    theme.bold()
                } else {
                    Default::default()
                },
            ),
        ]);
        lines.push(if is_selected {
            row.style(theme.selected())
        } else {
            row
        });

        let depends: Vec<&str> = view
            .task
            .dependencies
            .iter()
            .map(|dep| dep.identifier.as_str())
            .collect();
        let unblocks: Vec<&str> = plan
            .iter()
            .filter(|other| {
                other
                    .task
                    .dependencies
                    .iter()
                    .any(|dep| dep.id == view.task.id)
            })
            .map(|other| other.task.identifier.as_str())
            .collect();
        let mut links = vec![Span::styled(format!("{rail}   "), theme.dim())];
        if !depends.is_empty() {
            links.push(Span::styled("after ", theme.dim()));
            links.push(Span::styled(depends.join(", "), theme.id()));
        }
        if !unblocks.is_empty() {
            links.push(Span::styled(
                if depends.is_empty() {
                    "unblocks "
                } else {
                    "  unblocks "
                },
                theme.dim(),
            ));
            links.push(Span::styled(unblocks.join(", "), theme.id()));
        }
        if links.len() > 1 {
            lines.push(Line::from(links));
        }
        if is_selected {
            // `show_task` carries the review handoff; list rows may not.
            let source = detail
                .filter(|detail| detail.task.id == view.task.id)
                .unwrap_or(view);
            match source.review.as_ref().and_then(|review| review.handoff()) {
                Some(handoff) => lines.extend(handoff.lines().map(|line| {
                    Line::from(vec![
                        Span::styled(format!("{rail}   "), theme.dim()),
                        Span::raw(line.to_owned()),
                    ])
                })),
                None => lines.push(Line::styled(
                    format!("{rail}   No handoff yet"),
                    theme.dim(),
                )),
            }
        }
    }
    lines
}
