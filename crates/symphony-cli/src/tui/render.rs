use ratatui::{
    Frame,
    layout::{Constraint, Layout},
    style::{Modifier, Style},
    widgets::{Block, HighlightSpacing, Paragraph, Row, Table, TableState, Wrap},
};
use symphony_core::Dispatchability;

use super::{App, Dialog, EditField};
use crate::{route_summary, task_exhausted_limit_lines, task_usage_lines, views::TaskView};

pub(super) fn draw(frame: &mut Frame<'_>, app: &mut App) {
    let status = match &app.status {
        Some(status) => {
            let source = if status.service_running {
                "live"
            } else {
                "offline (last committed snapshot)"
            };
            format!(
                "Service {source} | Running {} | Queued {}",
                status.counts.active, status.counts.queued
            )
        }
        None => "Service status unavailable".to_owned(),
    };
    let status = [
        Some(status.as_str()),
        Some(app.notice.as_str()),
        app.refresh_error.as_deref(),
    ]
    .into_iter()
    .flatten()
    .filter(|line| !line.is_empty())
    .collect::<Vec<_>>()
    .join("\n");
    let status_widget = Paragraph::new(status).wrap(Wrap { trim: false });
    // Leave room for the task panes even if an error spans several lines.
    let status_height = status_widget
        .line_count(frame.area().width)
        .min(usize::from(frame.area().height / 2).max(1)) as u16;
    let [content, keys, footer] = Layout::vertical([
        Constraint::Min(0),
        Constraint::Length(2),
        Constraint::Length(status_height),
    ])
    .areas(frame.area());

    let help = match &app.dialog {
        Dialog::Create {
            title,
            description,
            editing_description,
        } => {
            let (title_marker, description_marker) = if *editing_description {
                (" ", ">")
            } else {
                (">", " ")
            };
            let form = format!(
                "{title_marker} Title: {title}\n{description_marker} Description:\n{description}"
            );
            let widget = Paragraph::new(form)
                .wrap(Wrap { trim: false })
                .block(Block::bordered().title("Create task"));
            let scroll = u16::try_from(
                widget
                    .line_count(content.width.saturating_sub(2))
                    .saturating_sub(usize::from(content.height)),
            )
            .unwrap_or(u16::MAX);
            frame.render_widget(
                widget.scroll((if *editing_description { scroll } else { 0 }, 0)),
                content,
            );
            "Tab switch field | Enter new line | F2 save | Esc back"
        }
        Dialog::Edit {
            identifier,
            title,
            priority,
            description,
            field,
            ..
        } => {
            let marker = |current: EditField| if *field == current { ">" } else { " " };
            let form = format!(
                "{} Title: {title}\n{} Priority (1–4, empty keeps current): {priority}\n{} Description:\n{description}",
                marker(EditField::Title),
                marker(EditField::Priority),
                marker(EditField::Description),
            );
            let widget = Paragraph::new(form)
                .wrap(Wrap { trim: false })
                .block(Block::bordered().title(format!("Edit {identifier}")));
            let scroll = u16::try_from(
                widget
                    .line_count(content.width.saturating_sub(2))
                    .saturating_sub(usize::from(content.height)),
            )
            .unwrap_or(u16::MAX);
            let scroll = if *field == EditField::Description {
                scroll
            } else {
                0
            };
            frame.render_widget(widget.scroll((scroll, 0)), content);
            "Tab switch field | Enter next field / new line | F2 save | Esc back"
        }
        Dialog::Cancel { identifier, .. } => {
            frame.render_widget(
                Paragraph::new(format!("Cancel {identifier}?"))
                    .block(Block::bordered().title("Confirm cancellation")),
                content,
            );
            "y confirm | n / Esc back"
        }
        Dialog::None => {
            let columns = if content.width < 90 {
                Layout::vertical([Constraint::Percentage(45), Constraint::Percentage(55)])
            } else {
                Layout::horizontal([Constraint::Percentage(52), Constraint::Percentage(48)])
            };
            let [list, detail] = columns.areas(content);
            if app.tasks.is_empty() {
                frame.render_widget(
                    Paragraph::new("No tasks.").block(Block::bordered().title("Tasks")),
                    list,
                );
            } else {
                let rows = app.tasks.iter().map(|view| {
                    let task = &view.task;
                    let mode = view
                        .journal
                        .as_ref()
                        .map(|journal| journal.effective_mode.to_string());
                    let provider = view
                        .route
                        .as_ref()
                        .and_then(|route| route.provider.as_ref())
                        .or(task.provider.as_ref())
                        .map(ToString::to_string);
                    Row::new([
                        task.identifier.clone(),
                        view.journal_state.to_string(),
                        task.priority
                            .map_or_else(|| "-".to_owned(), |priority| format!("P{priority}")),
                        mode.unwrap_or_else(|| "-".to_owned()),
                        provider.unwrap_or_else(|| "-".to_owned()),
                    ])
                });
                let table = Table::new(
                    rows,
                    [
                        Constraint::Fill(2),
                        Constraint::Fill(3),
                        Constraint::Length(3),
                        Constraint::Fill(2),
                        Constraint::Fill(2),
                    ],
                )
                .header(Row::new(["ID", "State", "Pri", "Mode", "Provider"]))
                .highlight_spacing(HighlightSpacing::Always)
                .highlight_symbol("> ")
                .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED))
                .block(Block::bordered().title("Tasks"));
                let selected = app
                    .tasks
                    .iter()
                    .position(|task| Some(&task.task.id) == app.selected_id.as_ref());
                frame.render_stateful_widget(
                    table,
                    list,
                    &mut TableState::default().with_selected(selected),
                );
            }
            let text = app
                .detail
                .as_ref()
                .or_else(|| app.selected())
                .map_or_else(|| "Select a task to inspect.".to_owned(), detail_text);
            let widget = Paragraph::new(text)
                .wrap(Wrap { trim: false })
                .block(Block::bordered().title("Task detail"));
            let max_scroll = widget
                .line_count(detail.width.saturating_sub(2))
                .saturating_sub(usize::from(detail.height));
            app.detail_scroll = app
                .detail_scroll
                .min(u16::try_from(max_scroll).unwrap_or(u16::MAX));
            frame.render_widget(widget.scroll((app.detail_scroll, 0)), detail);
            "↑↓ select | PgUp/PgDn detail | a add | e edit | 1–4 priority | c cancel | s start draft | r retry | q quit"
        }
    };
    frame.render_widget(Paragraph::new(help).wrap(Wrap { trim: true }), keys);
    frame.render_widget(status_widget, footer);
}

fn detail_text(view: &TaskView) -> String {
    let task = &view.task;
    let eligibility = match &task.dispatchability {
        Dispatchability::Eligible => "eligible".to_owned(),
        Dispatchability::Ineligible { reason } => format!("ineligible ({reason})"),
    };
    let mut lines = vec![
        format!("{} ({})", task.identifier, task.id),
        task.title.clone(),
        format!("tracker_state: {}", task.state),
        format!("journal_state: {}", view.journal_state),
        format!("dispatchability: {eligibility}"),
    ];
    if let Some(route) = &view.route {
        lines.push(route_summary(route));
    }
    if let Some(chain) = task.chain {
        lines.push(format!(
            "plan_step: {}/{} state={}",
            chain.index, chain.count, view.journal_state
        ));
    }
    if let Some(summary) = view.review.as_ref().and_then(|review| review.handoff()) {
        lines.push(format!("handoff: {summary}"));
    }
    if let Some(reason) = view
        .journal
        .as_ref()
        .and_then(|journal| journal.block_reason.as_ref())
    {
        lines.push(format!("block_reason: {reason}"));
    }
    lines.extend(task_usage_lines(view));
    lines.extend(task_exhausted_limit_lines(view));
    if let Some(description) = &task.description {
        lines.push(String::new());
        lines.push(description.clone());
    }
    lines.join("\n")
}
