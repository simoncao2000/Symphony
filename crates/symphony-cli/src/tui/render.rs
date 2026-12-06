use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::Style,
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Padding, Paragraph, Wrap},
};
use symphony_core::{ExecutionMode, JournalState};

use super::theme::{Theme, duration, fit, thousands, tilde};
use super::{App, Dialog, EditField, Filter, Menu, View, detail, plan};
use crate::views::TaskView;

/// Finished tasks shown under Done; older ones collapse to a count.
const DONE_LIMIT: usize = 5;
const GUTTER: &str = "│ ";
const ID_WIDTH: usize = 8;
const STEP_WIDTH: usize = 5;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Section {
    Running,
    NeedsYou,
    Queued,
    Done,
}

const SECTIONS: [(Section, &str, &str); 4] = [
    (Section::Running, "Running", "Nothing running"),
    (Section::NeedsYou, "Needs you", "Nothing needs you"),
    (Section::Queued, "Queued", "Queue is empty"),
    (Section::Done, "Done", "Nothing finished yet"),
];

pub(super) fn section_of(state: JournalState) -> Section {
    match state {
        JournalState::Preparing
        | JournalState::Running
        | JournalState::Verifying
        | JournalState::Canceling
        | JournalState::Recovering => Section::Running,
        JournalState::AwaitingHuman
        | JournalState::HumanReview
        | JournalState::Blocked
        | JournalState::BudgetExhausted => Section::NeedsYou,
        JournalState::Queued | JournalState::RetryWait => Section::Queued,
        JournalState::Done | JournalState::Canceled => Section::Done,
    }
}

impl Filter {
    fn admits(self, section: Section) -> bool {
        match self {
            Self::All => true,
            Self::NeedsYou => section == Section::NeedsYou,
            Self::Running => section == Section::Running,
            Self::Done => section == Section::Done,
        }
    }

    fn label(self) -> Option<&'static str> {
        match self {
            Self::All => None,
            Self::NeedsYou => Some("needs you"),
            Self::Running => Some("running"),
            Self::Done => Some("done"),
        }
    }
}

/// Tasks per section in display order; Done is newest first and not yet truncated.
fn grouped(tasks: &[TaskView]) -> [Vec<&TaskView>; 4] {
    let mut groups: [Vec<&TaskView>; 4] = Default::default();
    for view in tasks {
        let index = SECTIONS
            .iter()
            .position(|(section, ..)| *section == section_of(view.journal_state))
            .unwrap_or(0);
        groups[index].push(view);
    }
    groups[3].sort_by_key(|view| {
        std::cmp::Reverse(
            view.journal
                .as_ref()
                .map(|journal| journal.updated_at)
                .or(view.task.updated_at),
        )
    });
    groups
}

/// The rows the list shows, top to bottom. Arrow keys walk this order.
pub(super) fn display_order(tasks: &[TaskView], filter: Filter) -> Vec<&TaskView> {
    SECTIONS
        .iter()
        .zip(grouped(tasks))
        .filter(|((section, ..), _)| filter.admits(*section))
        .flat_map(|((section, ..), group)| {
            let limit = if *section == Section::Done {
                DONE_LIMIT
            } else {
                usize::MAX
            };
            group.into_iter().take(limit)
        })
        .collect()
}

pub(super) fn draw(frame: &mut Frame<'_>, app: &mut App) {
    let theme = Theme::new(app.no_color);
    let area = frame.area();
    let keys = Paragraph::new(key_hints(app, theme)).wrap(Wrap { trim: true });
    let keys_height = keys.line_count(area.width).min(2) as u16;
    let status = Paragraph::new(status_lines(app, theme)).wrap(Wrap { trim: false });
    // Leave room for the list even if an error spans several lines.
    let status_height = if app.notice.is_empty() && app.refresh_error.is_none() {
        0
    } else {
        status
            .line_count(area.width)
            .min(usize::from(area.height / 2).max(1)) as u16
    };
    let [content, status_area, keys_area] = Layout::vertical([
        Constraint::Min(0),
        Constraint::Length(status_height),
        Constraint::Length(keys_height),
    ])
    .areas(area);

    if matches!(app.dialog, Dialog::None) {
        draw_dashboard(frame, content, app, theme);
    } else {
        draw_dialog(frame, content, &app.dialog, theme);
    }
    frame.render_widget(status, status_area);
    frame.render_widget(keys, keys_area);
}

fn status_lines(app: &App, theme: Theme) -> Vec<Line<'static>> {
    let notice = (!app.notice.is_empty()).then(|| Line::from(app.notice.clone()));
    let error = app
        .refresh_error
        .as_ref()
        .map(|error| Line::styled(error.clone(), theme.error()));
    notice.into_iter().chain(error).collect()
}

/// `key description` pairs with the key bold and the description dim.
fn hint_spans(hints: &[(&'static str, &'static str)], theme: Theme) -> Vec<Span<'static>> {
    hints
        .iter()
        .flat_map(|(key, description)| {
            [
                Span::styled(*key, theme.bold()),
                Span::styled(format!(" {description}   "), theme.dim()),
            ]
        })
        .collect()
}

fn key_hints(app: &App, theme: Theme) -> Line<'static> {
    let hints: &[(&str, &str)] = match (&app.dialog, app.menu, app.view) {
        (Dialog::Create { .. }, ..) => &[
            ("Tab", "switch field"),
            ("Enter", "new line"),
            ("F2", "save"),
            ("Esc", "back"),
        ],
        (Dialog::Edit { .. }, ..) => &[
            ("Tab", "switch field"),
            ("Enter", "next field / new line"),
            ("F2", "save"),
            ("Esc", "back"),
        ],
        (Dialog::Cancel { .. }, ..) => &[("y", "confirm"), ("n / Esc", "back")],
        (Dialog::None, Some(_), _) => &[("Esc", "close")],
        (Dialog::None, None, View::List) => &[
            ("space", "menu"),
            ("enter", "open"),
            ("?", "keys"),
            ("q", "quit"),
        ],
        (Dialog::None, None, _) => &[
            ("esc", "back"),
            ("tab", "next view"),
            ("↑↓", "select"),
            ("space", "menu"),
        ],
    };
    Line::from(hint_spans(hints, theme))
}

fn draw_dialog(frame: &mut Frame<'_>, area: Rect, dialog: &Dialog, theme: Theme) {
    let (title, form, scroll_to_end) = match dialog {
        Dialog::Create {
            title,
            description,
            editing_description,
        } => {
            let (title_marker, description_marker) = if *editing_description {
                (" ", "›")
            } else {
                ("›", " ")
            };
            let form = format!(
                "{title_marker} Title: {title}\n{description_marker} Description:\n{description}"
            );
            ("Create task".to_owned(), form, *editing_description)
        }
        Dialog::Edit {
            identifier,
            title,
            priority,
            description,
            field,
            ..
        } => {
            let marker = |current: EditField| if *field == current { "›" } else { " " };
            let form = format!(
                "{} Title: {title}\n{} Priority (1–4, empty keeps current): {priority}\n{} Description:\n{description}",
                marker(EditField::Title),
                marker(EditField::Priority),
                marker(EditField::Description),
            );
            (
                format!("Edit {identifier}"),
                form,
                *field == EditField::Description,
            )
        }
        Dialog::Cancel { identifier, .. } => (
            "Confirm cancellation".to_owned(),
            format!("Cancel {identifier}?"),
            false,
        ),
        Dialog::None => return,
    };
    let widget = Paragraph::new(form).wrap(Wrap { trim: false }).block(
        Block::bordered()
            .border_style(theme.dim())
            .title(Span::styled(format!(" {title} "), theme.bold()))
            .padding(Padding::horizontal(1)),
    );
    let overflow = widget
        .line_count(area.width.saturating_sub(4))
        .saturating_sub(usize::from(area.height.saturating_sub(2)));
    let scroll = if scroll_to_end {
        u16::try_from(overflow).unwrap_or(u16::MAX)
    } else {
        0
    };
    frame.render_widget(widget.scroll((scroll, 0)), area);
}

fn draw_dashboard(frame: &mut Frame<'_>, area: Rect, app: &mut App, theme: Theme) {
    let header = header_lines(app, theme);
    let [header_area, body] =
        Layout::vertical([Constraint::Length(header.len() as u16), Constraint::Min(0)]).areas(area);
    frame.render_widget(Paragraph::new(header), header_area);
    if app.view == View::List {
        let needs = app
            .selected()
            .and_then(|view| detail::needs_you(view, theme));
        let [list, needs_area] = Layout::vertical([
            Constraint::Min(0),
            Constraint::Length(u16::from(needs.is_some())),
        ])
        .areas(body);
        draw_task_list(frame, list, app, theme);
        if let Some(line) = needs {
            let mut spans = vec![Span::styled("└ ", theme.dim())];
            spans.extend(line.spans);
            frame.render_widget(Paragraph::new(Line::from(spans)), needs_area);
        }
    } else {
        draw_view(frame, body, app, theme);
    }
    if let Some(menu) = app.menu {
        draw_menu(frame, area, menu, theme);
    }
}

/// Two lines: identity and service on the first, task counts on the second.
fn header_lines(app: &App, theme: Theme) -> Vec<Line<'static>> {
    let gap = || Span::raw("  ");
    let mut first = vec![
        Span::styled("┌ ", theme.dim()),
        Span::styled("SYMPHONY", theme.bold()),
        gap(),
    ];
    match &app.status {
        Some(status) if status.service_running => {
            first.push(Span::styled("● ", theme.good()));
            first.push(Span::raw("online"));
        }
        Some(_) => first.push(Span::styled("○ offline, last snapshot", theme.dim())),
        None => first.push(Span::styled("○ unavailable", theme.error())),
    }
    if let Some(status) = &app.status {
        first.extend([gap(), Span::styled("agents ", theme.dim())]);
        first.push(Span::styled(
            status.active_workers.len().to_string(),
            theme.number(),
        ));
        first.push(Span::styled("/", theme.dim()));
        first.push(match status.max_concurrent_agents {
            Some(cap) => Span::styled(cap.to_string(), theme.number()),
            None => Span::styled("-", theme.dim()),
        });
        if !status.active_quota_cooldowns.is_empty() {
            first.push(Span::styled(
                format!(" ({} cooling down)", status.active_quota_cooldowns.len()),
                theme.dim(),
            ));
        }
    }
    let total: u64 = app
        .tasks
        .iter()
        .filter_map(|view| view.journal.as_ref())
        .map(|journal| journal.usage.known_total_tokens)
        .sum();
    first.extend([
        gap(),
        Span::styled("tokens ", theme.dim()),
        Span::styled(thousands(total), theme.number()),
    ]);
    if let Some(path) = &app.project {
        first.extend([gap(), Span::styled(tilde(path), theme.id())]);
    }

    let mut second = vec![Span::styled(GUTTER, theme.dim())];
    for (index, ((_, name, _), group)) in SECTIONS.iter().zip(grouped(&app.tasks)).enumerate() {
        if index > 0 {
            second.push(Span::styled(" | ", theme.dim()));
        }
        second.push(Span::styled(group.len().to_string(), theme.number()));
        second.push(Span::styled(
            format!(" {}", name.to_lowercase()),
            theme.dim(),
        ));
    }
    if let Some(label) = app.filter.label() {
        second.push(Span::styled("   showing ", theme.dim()));
        second.push(Span::styled(label, theme.bold()));
    }
    if let Some(at) = app.refreshed_at {
        second.push(Span::styled(
            format!("   refreshed {} ago", duration(at.elapsed().as_secs())),
            theme.dim(),
        ));
    }
    vec![Line::from(first), Line::from(second)]
}

fn task_row(view: &TaskView, selected: bool, title_width: usize, theme: Theme) -> Line<'static> {
    let task = &view.task;
    let step = task.chain.map_or_else(
        || "-".to_owned(),
        |chain| format!("{}/{}", chain.index, chain.count),
    );
    let mode = view
        .journal
        .as_ref()
        .map(|journal| journal.effective_mode)
        .filter(|mode| *mode != ExecutionMode::Auto)
        .map(|mode| format!(" {mode}"))
        .unwrap_or_default();
    let title_width = title_width.saturating_sub(mode.chars().count());
    let line = Line::from(vec![
        Span::styled(GUTTER, theme.dim()),
        Span::styled(if selected { "› " } else { "  " }, theme.bold()),
        Span::styled("• ", theme.dot(view.journal_state)),
        Span::styled(fit(&task.identifier, ID_WIDTH), theme.id()),
        Span::raw(fit(&step, STEP_WIDTH)),
        Span::raw(fit(&task.title, title_width)),
        Span::styled(mode, theme.dim()),
    ]);
    if selected {
        line.style(theme.selected())
    } else {
        line
    }
}

fn draw_task_list(frame: &mut Frame<'_>, area: Rect, app: &App, theme: Theme) {
    let dim = theme.dim();
    // Gutter, marker and dot take six cells.
    let title_width = usize::from(area.width).saturating_sub(6 + ID_WIDTH + STEP_WIDTH);
    let heading = Line::styled(
        format!(
            "{GUTTER}    {}{}TITLE",
            fit("ID", ID_WIDTH),
            fit("STEP", STEP_WIDTH)
        ),
        dim,
    );
    let rule = Line::styled(
        format!(
            "{GUTTER}{}",
            "─".repeat(usize::from(area.width).saturating_sub(2))
        ),
        dim,
    );

    let mut lines = Vec::new();
    let mut selected_line = None;
    for ((section, name, empty), group) in SECTIONS.iter().zip(grouped(&app.tasks)) {
        if !app.filter.admits(*section) {
            continue;
        }
        lines.push(Line::from(vec![
            Span::styled("├ ", dim),
            Span::styled(*name, theme.bold()),
            Span::styled(format!(" {}", group.len()), dim),
        ]));
        if group.is_empty() {
            lines.push(Line::styled(format!("{GUTTER}  {empty}"), dim));
        }
        let hidden = if *section == Section::Done {
            group.len().saturating_sub(DONE_LIMIT)
        } else {
            0
        };
        for view in group.iter().take(group.len() - hidden) {
            let selected = app.selected_id.as_ref() == Some(&view.task.id);
            if selected {
                selected_line = Some(lines.len());
            }
            lines.push(task_row(view, selected, title_width, theme));
        }
        if hidden > 0 {
            lines.push(Line::styled(
                format!("{GUTTER}  {hidden} older in `symphony task list`"),
                dim,
            ));
        }
    }

    let [heading_area, rule_area, rows_area] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Min(0),
    ])
    .areas(area);
    // Keep the selected row on screen; the section title above it scrolls away first.
    let height = usize::from(rows_area.height);
    let offset = selected_line
        .filter(|line| *line >= height)
        .map_or(0, |line| line + 1 - height);
    frame.render_widget(Paragraph::new(heading), heading_area);
    frame.render_widget(Paragraph::new(rule), rule_area);
    frame.render_widget(
        Paragraph::new(lines).scroll((u16::try_from(offset).unwrap_or(u16::MAX), 0)),
        rows_area,
    );
}

/// The detail, plan, usage and help panes, full width under the header.
fn draw_view(frame: &mut Frame<'_>, area: Rect, app: &mut App, theme: Theme) {
    let selected = app.detail.as_ref().or_else(|| app.selected());
    let (title, lines) = match app.view {
        View::Help => ("Keys".to_owned(), help_lines(theme)),
        _ if selected.is_none() => (
            "Nothing selected".to_owned(),
            vec![Line::styled(
                "Add a task with a, or pick one from the list.",
                theme.dim(),
            )],
        ),
        View::Detail | View::List => (
            "Detail".to_owned(),
            selected.map_or_else(Vec::new, |view| {
                detail::card(view, app.status.as_ref(), theme)
            }),
        ),
        View::Usage => (
            "Usage and budgets".to_owned(),
            selected.map_or_else(Vec::new, |view| {
                detail::usage(view, app.status.as_ref(), theme)
            }),
        ),
        View::Plan => (
            "Plan".to_owned(),
            plan::lines(
                &app.tasks,
                app.detail.as_ref(),
                app.selected_id.as_ref(),
                theme,
            ),
        ),
    };
    let widget = Paragraph::new(lines).wrap(Wrap { trim: false }).block(
        Block::new()
            .borders(Borders::LEFT | Borders::TOP)
            .border_style(theme.dim())
            .title(Span::styled(format!(" {title} "), theme.bold()))
            .padding(Padding::horizontal(1)),
    );
    let max_scroll = widget
        .line_count(area.width.saturating_sub(3))
        .saturating_sub(usize::from(area.height.saturating_sub(1)));
    app.detail_scroll = app
        .detail_scroll
        .min(u16::try_from(max_scroll).unwrap_or(u16::MAX));
    frame.render_widget(widget.scroll((app.detail_scroll, 0)), area);
}

type Entries = &'static [(&'static str, &'static str)];

const LEADER: Entries = &[
    ("d", "detail"),
    ("p", "plan"),
    ("u", "usage and budgets"),
    ("t", "+task actions"),
    ("f", "+filter"),
    ("?", "all keys"),
];
const TASKS: Entries = &[
    ("a", "add"),
    ("e", "edit"),
    ("1–4", "priority"),
    ("c", "cancel"),
    ("s", "start draft"),
    ("r", "retry"),
];
const FILTERS: Entries = &[
    ("a", "all"),
    ("n", "needs you"),
    ("r", "running"),
    ("d", "done"),
];

/// The which-key panel, docked above the footer.
fn draw_menu(frame: &mut Frame<'_>, area: Rect, menu: Menu, theme: Theme) {
    let (title, entries) = match menu {
        Menu::Leader => ("space", LEADER),
        Menu::Tasks => ("space t  task actions", TASKS),
        Menu::Filter => ("space f  filter", FILTERS),
    };
    let column = 24;
    let columns = (usize::from(area.width.saturating_sub(4)) / column).clamp(1, 3);
    let lines: Vec<Line<'static>> = entries
        .chunks(columns)
        .map(|row| {
            Line::from(
                row.iter()
                    .flat_map(|(key, description)| {
                        [
                            Span::styled(fit(key, 4), theme.bold()),
                            Span::styled(fit(description, column - 4), theme.dim()),
                        ]
                    })
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    let height = (lines.len() as u16 + 2).min(area.height);
    let panel = Rect {
        y: area.bottom().saturating_sub(height),
        height,
        ..area
    };
    frame.render_widget(Clear, panel);
    frame.render_widget(
        Paragraph::new(lines).block(
            Block::new()
                .borders(Borders::TOP)
                .border_style(theme.dim())
                .title(Span::styled(format!(" {title} "), theme.bold()))
                .padding(Padding::new(2, 2, 0, 1)),
        ),
        panel,
    );
}

fn help_lines(theme: Theme) -> Vec<Line<'static>> {
    let groups: [(&str, Entries); 4] = [
        (
            "Move",
            &[
                ("↑↓", "select a task"),
                ("enter", "open detail"),
                ("tab", "next view: detail, plan, usage"),
                ("PgUp/PgDn", "scroll a view"),
                ("esc / q", "back to the list"),
                ("q", "quit from the list"),
            ],
        ),
        ("space", LEADER),
        ("Tasks (space t, or directly)", TASKS),
        ("Filter (space f)", FILTERS),
    ];
    let mut lines = Vec::new();
    for (heading, entries) in groups {
        if !lines.is_empty() {
            lines.push(Line::default());
        }
        lines.push(Line::styled(heading, theme.bold()));
        for (key, description) in entries {
            lines.push(Line::from(vec![
                Span::styled(format!("  {}", fit(key, 12)), Style::new()),
                Span::styled(*description, theme.dim()),
            ]));
        }
    }
    lines
}
