use std::io::{self, IsTerminal};
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::{Terminal, backend::Backend};
use symphony_core::TaskId;
use symphony_trackers::CreateTaskInput;

use crate::project::ProjectPaths;
use crate::views::{StatusView, TaskView};
use crate::{
    LocalTaskAddArgs, cancel_task, list_tasks, read_status, retry_task, set_task_priority,
    show_task, start_task, submit_local_task_add,
};

mod render;
#[cfg(test)]
mod tests;

const REFRESH_INTERVAL: Duration = Duration::from_millis(1500);
const IPC_DEADLINE: Duration = Duration::from_secs(2);

#[derive(Default)]
struct App {
    status: Option<StatusView>,
    tasks: Vec<TaskView>,
    selected_id: Option<TaskId>,
    detail: Option<TaskView>,
    detail_scroll: u16,
    dialog: Dialog,
    notice: String,
    refresh_error: Option<String>,
}

#[derive(Default)]
enum Dialog {
    #[default]
    None,
    Create {
        title: String,
        description: String,
        editing_description: bool,
    },
    Cancel {
        id: TaskId,
        identifier: String,
    },
}

impl App {
    fn selected(&self) -> Option<&TaskView> {
        self.selected_id
            .as_ref()
            .and_then(|id| self.tasks.iter().find(|task| task.task.id == *id))
    }

    fn select(&mut self, id: Option<TaskId>) {
        if self.selected_id != id {
            self.selected_id = id;
            self.detail_scroll = 0;
            self.detail = None;
        }
    }

    fn move_selection(&mut self, offset: isize) {
        if let Some(index) = self
            .tasks
            .iter()
            .position(|task| Some(&task.task.id) == self.selected_id.as_ref())
        {
            let next = index
                .saturating_add_signed(offset)
                .min(self.tasks.len() - 1);
            self.select(Some(self.tasks[next].task.id.clone()));
        }
    }

    async fn refresh(&mut self, paths: &ProjectPaths) -> Result<()> {
        let (status, list) = tokio::try_join!(read_status(paths), list_tasks(paths, None))?;
        self.status = Some(status);
        self.tasks = list.tasks;
        if self.selected().is_none() {
            self.select(self.tasks.first().map(|task| task.task.id.clone()));
        }
        self.detail = match &self.selected_id {
            Some(id) => Some(show_task(paths, id.to_string()).await?),
            None => None,
        };
        Ok(())
    }

    async fn handle_key(&mut self, paths: &ProjectPaths, key: KeyEvent) -> bool {
        match tokio::time::timeout(IPC_DEADLINE, self.apply_key(paths, key)).await {
            Ok(refresh) => refresh,
            Err(_) => {
                self.notice = "Timed out; the request may still have applied".to_owned();
                true
            }
        }
    }

    async fn apply_key(&mut self, paths: &ProjectPaths, key: KeyEvent) -> bool {
        match &mut self.dialog {
            Dialog::Create {
                title,
                description,
                editing_description,
            } => match key.code {
                KeyCode::Esc => self.dialog = Dialog::None,
                KeyCode::Tab | KeyCode::BackTab => *editing_description = !*editing_description,
                KeyCode::F(2) => {
                    let result = create(paths, title.clone(), description.clone()).await;
                    if result.is_ok() {
                        self.dialog = Dialog::None;
                    }
                    self.report(result, "Task created");
                    return true;
                }
                KeyCode::Enter if *editing_description => description.push('\n'),
                KeyCode::Enter => *editing_description = true,
                KeyCode::Backspace => {
                    let field = if *editing_description {
                        description
                    } else {
                        title
                    };
                    field.pop();
                }
                KeyCode::Char(character)
                    if !key
                        .modifiers
                        .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT)
                        && !character.is_control() =>
                {
                    let field = if *editing_description {
                        description
                    } else {
                        title
                    };
                    field.push(character);
                }
                _ => {}
            },
            Dialog::Cancel { id, .. } => match key.code {
                KeyCode::Char('y') => {
                    let id = id.clone();
                    self.dialog = Dialog::None;
                    self.report(cancel(paths, id).await, "Task canceled");
                    return true;
                }
                KeyCode::Esc | KeyCode::Char('n') => self.dialog = Dialog::None,
                _ => {}
            },
            Dialog::None => match key.code {
                KeyCode::Up => self.move_selection(-1),
                KeyCode::Down => self.move_selection(1),
                KeyCode::PageUp => self.detail_scroll = self.detail_scroll.saturating_sub(5),
                KeyCode::PageDown => self.detail_scroll = self.detail_scroll.saturating_add(5),
                KeyCode::Char('a') => {
                    self.dialog = Dialog::Create {
                        title: String::new(),
                        description: String::new(),
                        editing_description: false,
                    };
                }
                KeyCode::Char('c') => {
                    if let Some(task) = self.selected() {
                        self.dialog = Dialog::Cancel {
                            id: task.task.id.clone(),
                            identifier: task.task.identifier.clone(),
                        };
                    }
                }
                KeyCode::Char(character @ '1'..='4') => {
                    if let Some(task) = self.selected() {
                        let priority = character as u8 - b'0';
                        let result = prioritize(paths, task, priority).await;
                        self.report(result, "Priority updated");
                        return true;
                    }
                }
                KeyCode::Char('s') => {
                    if let Some(task) = self.selected() {
                        let result =
                            start_task(paths, task.task.id.to_string(), Some(task.task.revision))
                                .await
                                .map(|view| view.task.id);
                        self.report(result, "Draft started");
                        return true;
                    }
                }
                KeyCode::Char('r') => {
                    if let Some(id) = self.selected_id.clone() {
                        self.report(retry(paths, id).await, "Retry requested");
                        return true;
                    }
                }
                _ => {}
            },
        }
        false
    }

    fn report(&mut self, result: Result<TaskId>, success: &str) {
        self.notice = match result {
            Ok(id) => {
                self.select(Some(id));
                success.to_owned()
            }
            Err(error) => format!("{error:#}"),
        };
    }
}

async fn create(paths: &ProjectPaths, title: String, description: String) -> Result<TaskId> {
    let input = CreateTaskInput {
        idempotency_key: None,
        title,
        description: (!description.is_empty()).then_some(description),
        priority: None,
        labels: Vec::new(),
        dependencies: Vec::new(),
        provider: None,
        category: None,
        created_at: None,
    };
    let args = LocalTaskAddArgs {
        command_name: "task add",
        input,
        mode: None,
        owner: None,
        parent: None,
        workspace_key: None,
        draft: false,
        plan_split: None,
    };
    Ok(submit_local_task_add(paths, args).await?.task.id)
}

async fn prioritize(paths: &ProjectPaths, task: &TaskView, priority: u8) -> Result<TaskId> {
    let view = set_task_priority(
        paths,
        task.task.id.to_string(),
        priority,
        Some(task.task.revision),
    )
    .await?;
    Ok(view.task.id)
}

async fn cancel(paths: &ProjectPaths, id: TaskId) -> Result<TaskId> {
    Ok(
        cancel_task(paths, id.to_string(), "operator canceled".to_owned())
            .await?
            .task
            .id,
    )
}

async fn retry(paths: &ProjectPaths, id: TaskId) -> Result<TaskId> {
    Ok(
        retry_task(paths, id.to_string(), None, None, None, None, None)
            .await?
            .task
            .id,
    )
}

pub(crate) async fn run(paths: &ProjectPaths) -> Result<()> {
    ensure!(
        io::stdin().is_terminal() && io::stdout().is_terminal(),
        "symphony tui requires an interactive terminal"
    );
    // Ratatui installs a panic hook before changing terminal modes. Always
    // restore on return too, including when initialization fails partway.
    let result = match ratatui::try_init() {
        Ok(mut terminal) => app_loop(paths, &mut terminal, read_event).await,
        Err(error) => Err(error.into()),
    };
    let restored = ratatui::try_restore();
    result?;
    restored?;
    Ok(())
}

fn read_event(wait: Duration) -> io::Result<Option<Event>> {
    if event::poll(wait)? {
        event::read().map(Some)
    } else {
        Ok(None)
    }
}

async fn app_loop<B, F>(
    paths: &ProjectPaths,
    terminal: &mut Terminal<B>,
    mut next_event: F,
) -> Result<()>
where
    B: Backend,
    B::Error: Send + Sync + 'static,
    F: FnMut(Duration) -> io::Result<Option<Event>>,
{
    let mut app = App::default();
    let mut next_refresh = Instant::now();
    loop {
        if Instant::now() >= next_refresh {
            app.refresh_error = match tokio::time::timeout(IPC_DEADLINE, app.refresh(paths)).await {
                Ok(result) => result.err().map(|error| format!("{error:#}")),
                Err(_) => Some("Timed out refreshing Symphony status".to_owned()),
            };
            next_refresh = Instant::now() + REFRESH_INTERVAL;
        }
        terminal.draw(|frame| render::draw(frame, &mut app))?;
        if let Some(Event::Key(key)) =
            next_event(next_refresh.saturating_duration_since(Instant::now()))?
            && key.kind == KeyEventKind::Press
        {
            if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL)
                || key.code == KeyCode::Char('q') && matches!(app.dialog, Dialog::None)
            {
                return Ok(());
            }
            if app.handle_key(paths, key).await {
                next_refresh = Instant::now();
            }
        }
    }
}
