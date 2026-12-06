use ratatui::backend::TestBackend;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;

use super::*;
use crate::ipc::{IpcRequest, IpcResponse};
use crate::service::TestWorkerMode;
use crate::{Cli, Command, run_async_cli, run_service, run_stop, run_task_action};
use clap::Parser;
use ratatui::style::{Color, Modifier};
use symphony_core::JournalState;

#[path = "../../tests/support/local_workflow.rs"]
mod local_workflow;

fn rendered(app: &mut App) -> String {
    rendered_at(app, 120, 28)
}

fn draw_at(app: &mut App, width: u16, height: u16) -> Terminal<TestBackend> {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal.draw(|frame| render::draw(frame, app)).unwrap();
    terminal
}

fn rendered_at(app: &mut App, width: u16, height: u16) -> String {
    let terminal = draw_at(app, width, height);
    terminal
        .backend()
        .buffer()
        .content
        .chunks(usize::from(width))
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n")
}

fn line_of(screen: &str, text: &str) -> usize {
    screen
        .lines()
        .position(|line| line.contains(text))
        .unwrap_or_else(|| panic!("missing {text} in\n{screen}"))
}

/// An app over `titles.len()` fresh local tasks, refreshed once.
async fn app_with_tasks(titles: &[&str]) -> Result<(tempfile::TempDir, ProjectPaths, App)> {
    let dir = tempdir()?;
    let paths = ProjectPaths::resolve(Some(dir.path().join("state")))?;
    for title in titles {
        create(&paths, (*title).into(), String::new()).await?;
    }
    let mut app = App::default();
    app.refresh(&paths).await?;
    Ok((dir, paths, app))
}

async fn keys(app: &mut App, paths: &ProjectPaths, codes: &[KeyCode]) {
    for code in codes {
        app.handle_key(paths, press(*code)).await;
    }
}

/// A claimed-task journal record with 68,387 known tokens, 3 turns and 18s of execution.
fn fixture_journal(view: &TaskView) -> symphony_core::JournalTaskRecord {
    let mut usage = serde_json::to_value(symphony_core::UsageCoverage::default()).unwrap();
    usage["known_total_tokens"] = json!(68_387);
    serde_json::from_value(json!({
        "tracker_id": view.task.tracker_id,
        "task_id": view.task.id,
        "state": view.journal_state,
        "journal_revision": 1,
        "current_generation": 1,
        "cumulative_attempts": 1,
        "task_turns_used": 3,
        "extra_turns_allowance": 0,
        "active_execution_ms": 18_000,
        "extra_seconds_allowance": 0,
        "extra_tokens_allowance": 0,
        "failure_count": 0,
        "operator_retry_budget": 0,
        "retry_is_recheck": false,
        "fenced": false,
        "usage": usage,
        "worktree_path": "/tmp/symphony-fixture/worktree",
        "updated_at": "2026-12-06T00:00:00Z"
    }))
    .unwrap()
}

#[test]
fn formats_thousands_and_durations() {
    assert_eq!(theme::thousands(0), "0");
    assert_eq!(theme::thousands(999), "999");
    assert_eq!(theme::thousands(68_387), "68,387");
    assert_eq!(theme::thousands(1_234_567), "1,234,567");
    assert_eq!(theme::duration(18), "18s");
    assert_eq!(theme::duration(79), "1m 19s");
    assert_eq!(theme::duration(4 * 3600), "4h");
    assert_eq!(theme::fit("abcdef", 4), "abc…");
    assert_eq!(theme::fit("ab", 4), "ab  ");
}

#[tokio::test]
async fn renders_empty_and_offline_snapshot() -> Result<()> {
    let (_dir, _paths, mut app) = app_with_tasks(&[]).await?;
    let screen = rendered(&mut app);
    for text in [
        "SYMPHONY",
        "offline, last snapshot",
        "tokens 0",
        "0 running | 0 needs you | 0 queued | 0 done",
        "Nothing running",
        "Nothing needs you",
        "Queue is empty",
        "Nothing finished yet",
    ] {
        assert!(screen.contains(text), "missing {text} in\n{screen}");
    }
    Ok(())
}

#[tokio::test]
async fn default_screen_is_calm_and_shows_no_detail_pane() -> Result<()> {
    let dir = tempdir()?;
    let paths = ProjectPaths::resolve(Some(dir.path().join("state")))?;
    create(&paths, "Example task".into(), "First line".into()).await?;
    let mut app = App::default();
    app.refresh(&paths).await?;
    let screen = rendered(&mut app);
    assert!(screen.contains("› • SYM-1"), "{screen}");
    assert!(screen.contains("Example task"));
    assert!(
        screen
            .lines()
            .last()
            .unwrap()
            .starts_with("space menu   enter open   ? keys   q quit")
    );
    for hidden in ["Detail", "First line", "STATE", "TOKENS", "Handoff"] {
        assert!(!screen.contains(hidden), "unexpected {hidden} in\n{screen}");
    }
    Ok(())
}

#[tokio::test]
async fn sections_group_tasks_by_state() -> Result<()> {
    let (_dir, _paths, mut app) = app_with_tasks(&["one", "two", "three", "four", "five"]).await?;
    let states = [
        JournalState::Done,
        JournalState::Running,
        JournalState::HumanReview,
        JournalState::Queued,
        JournalState::Blocked,
    ];
    for (view, state) in app.tasks.iter_mut().zip(states) {
        view.journal_state = state;
    }
    let order: Vec<_> = render::display_order(&app.tasks, Filter::All)
        .iter()
        .map(|view| view.task.title.clone())
        .collect();
    assert_eq!(order, ["two", "three", "five", "four", "one"]);

    let screen = rendered(&mut app);
    assert!(screen.contains("1 running | 2 needs you | 1 queued | 1 done"));
    let running = line_of(&screen, "├ Running 1");
    let needs = line_of(&screen, "├ Needs you 2");
    let queued = line_of(&screen, "├ Queued 1");
    let done = line_of(&screen, "├ Done 1");
    assert!(running < line_of(&screen, " two") && line_of(&screen, " two") < needs);
    assert!(needs < line_of(&screen, " three") && line_of(&screen, " five") < queued);
    assert!(queued < line_of(&screen, " four") && done < line_of(&screen, " one"));
    Ok(())
}

#[tokio::test]
async fn leader_opens_which_key_and_each_view() -> Result<()> {
    let (_dir, paths, mut app) = app_with_tasks(&["Example task"]).await?;
    keys(&mut app, &paths, &[KeyCode::Char(' ')]).await;
    let screen = rendered(&mut app);
    for text in [
        "detail",
        "plan",
        "usage and budgets",
        "+task actions",
        "+filter",
        "all keys",
    ] {
        assert!(screen.contains(text), "missing {text} in\n{screen}");
    }
    keys(&mut app, &paths, &[KeyCode::Esc]).await;
    assert_eq!(app.menu, None);

    keys(&mut app, &paths, &[KeyCode::Char(' '), KeyCode::Char('d')]).await;
    assert_eq!(app.view, View::Detail);
    let screen = rendered(&mut app);
    assert!(
        screen.contains(" Detail ") && screen.contains(" Queued  SYM-1"),
        "{screen}"
    );

    keys(&mut app, &paths, &[KeyCode::Char(' '), KeyCode::Char('p')]).await;
    assert!(rendered(&mut app).contains("SYM-1 is not part of a plan"));
    keys(&mut app, &paths, &[KeyCode::Char(' '), KeyCode::Char('u')]).await;
    assert!(rendered(&mut app).contains(" Usage and budgets "));
    keys(&mut app, &paths, &[KeyCode::Tab]).await;
    assert_eq!(app.view, View::Detail);
    keys(&mut app, &paths, &[KeyCode::Tab]).await;
    assert_eq!(app.view, View::Plan);

    keys(&mut app, &paths, &[KeyCode::Esc]).await;
    assert_eq!(app.view, View::List);
    keys(&mut app, &paths, &[KeyCode::Enter]).await;
    assert_eq!(app.view, View::Detail);
    keys(&mut app, &paths, &[KeyCode::Char('q')]).await;
    assert_eq!(app.view, View::List);
    keys(&mut app, &paths, &[KeyCode::Char('?')]).await;
    assert!(rendered(&mut app).contains("quit from the list"));
    Ok(())
}

#[tokio::test]
async fn filter_changes_the_visible_rows() -> Result<()> {
    let (_dir, paths, mut app) = app_with_tasks(&["queued one", "finished one"]).await?;
    app.tasks[1].journal_state = JournalState::Done;
    keys(&mut app, &paths, &[KeyCode::Char(' '), KeyCode::Char('f')]).await;
    assert!(rendered(&mut app).contains("needs you"));
    keys(&mut app, &paths, &[KeyCode::Char('d')]).await;
    assert_eq!(app.filter, Filter::Done);
    let screen = rendered(&mut app);
    assert!(screen.contains("finished one") && screen.contains("showing done"));
    assert!(!screen.contains("queued one") && !screen.contains("├ Queued"));
    assert_eq!(app.selected().unwrap().task.title, "finished one");

    keys(
        &mut app,
        &paths,
        &[KeyCode::Char(' '), KeyCode::Char('f'), KeyCode::Char('n')],
    )
    .await;
    assert!(rendered(&mut app).contains("Nothing needs you"));
    keys(
        &mut app,
        &paths,
        &[KeyCode::Char(' '), KeyCode::Char('f'), KeyCode::Char('a')],
    )
    .await;
    let screen = rendered(&mut app);
    assert!(screen.contains("queued one") && screen.contains("finished one"));
    Ok(())
}

#[tokio::test]
async fn direct_keys_and_task_menu_open_the_same_dialogs() -> Result<()> {
    let (_dir, paths, mut app) = app_with_tasks(&["Example task"]).await?;
    for prefix in [&[][..], &[KeyCode::Char(' '), KeyCode::Char('t')][..]] {
        keys(&mut app, &paths, prefix).await;
        keys(&mut app, &paths, &[KeyCode::Char('a')]).await;
        assert!(matches!(app.dialog, Dialog::Create { .. }));
        keys(&mut app, &paths, &[KeyCode::Esc]).await;
        keys(&mut app, &paths, prefix).await;
        keys(&mut app, &paths, &[KeyCode::Char('e')]).await;
        assert!(matches!(app.dialog, Dialog::Edit { .. }));
        keys(&mut app, &paths, &[KeyCode::Esc]).await;
        keys(&mut app, &paths, prefix).await;
        keys(&mut app, &paths, &[KeyCode::Char('c')]).await;
        assert!(matches!(app.dialog, Dialog::Cancel { .. }));
        keys(&mut app, &paths, &[KeyCode::Esc]).await;
    }
    keys(
        &mut app,
        &paths,
        &[KeyCode::Char(' '), KeyCode::Char('t'), KeyCode::Char('3')],
    )
    .await;
    assert_eq!(app.notice, "Priority updated");
    Ok(())
}

#[tokio::test]
async fn fits_eighty_by_twenty_four() -> Result<()> {
    let long = "A deliberately long task title that cannot fit in an eighty column terminal";
    let (_dir, paths, mut app) = app_with_tasks(&[long, "short"]).await?;
    let screen = rendered_at(&mut app, 80, 24);
    for text in [
        "SYMPHONY",
        "├ Running",
        "├ Needs you",
        "├ Queued",
        "├ Done",
        "space menu",
        "…",
    ] {
        assert!(screen.contains(text), "missing {text} in\n{screen}");
    }
    assert!(!screen.contains(long));
    keys(&mut app, &paths, &[KeyCode::Enter]).await;
    let screen = rendered_at(&mut app, 80, 24);
    assert!(
        screen.contains(" Detail ") && screen.contains("cannot fit"),
        "{screen}"
    );
    keys(&mut app, &paths, &[KeyCode::Esc, KeyCode::Char(' ')]).await;
    let screen = rendered_at(&mut app, 80, 24);
    assert!(
        screen.contains("+task actions") && screen.contains("Esc close"),
        "{screen}"
    );
    Ok(())
}

#[tokio::test]
async fn no_color_keeps_layout_and_bold_but_drops_colour() -> Result<()> {
    let (_dir, _paths, mut app) = app_with_tasks(&["Example task"]).await?;
    let colored = draw_at(&mut app, 100, 24);
    assert!(
        colored
            .backend()
            .buffer()
            .content
            .iter()
            .any(|cell| cell.fg != Color::Reset)
    );
    app.no_color = true;
    let plain = draw_at(&mut app, 100, 24);
    let cells = &plain.backend().buffer().content;
    assert!(
        cells
            .iter()
            .all(|cell| cell.fg == Color::Reset && cell.bg == Color::Reset)
    );
    assert!(
        cells
            .iter()
            .any(|cell| cell.modifier.contains(Modifier::BOLD))
    );
    assert_eq!(rendered_at(&mut app, 100, 24), {
        app.no_color = false;
        rendered_at(&mut app, 100, 24)
    });
    Ok(())
}

#[tokio::test]
async fn detail_card_says_what_is_needed_and_hides_internals() -> Result<()> {
    let (_dir, paths, mut app) = app_with_tasks(&["Example task"]).await?;
    let id = app.tasks[0].task.id.clone();
    // Offline local tasks have no journal record until a service claims them.
    app.tasks[0].journal = Some(fixture_journal(&app.tasks[0]));

    app.tasks[0].journal_state = JournalState::HumanReview;
    app.detail = None;
    let screen = rendered(&mut app);
    assert!(
        screen.contains("└ Ready for review — `symphony task done SYM-1`"),
        "{screen}"
    );

    app.tasks[0].journal_state = JournalState::AwaitingHuman;
    let request = serde_json::from_value(json!({
        "request_id": "req-1",
        "task_id": id,
        "kind": "approval",
        "summary": "Push the release branch?",
        "bound_task_revision": 1,
        "bound_journal_revision": 1,
        "status": "pending",
        "created_at": "2026-12-06T00:00:00Z"
    }))?;
    app.tasks[0].journal.as_mut().unwrap().pending_request = Some(request);
    assert!(rendered(&mut app).contains("Approval needed: Push the release branch?"));

    app.tasks[0].journal_state = JournalState::Blocked;
    app.tasks[0].journal.as_mut().unwrap().block_reason = Some("dependency SYM-0 failed".into());
    keys(&mut app, &paths, &[KeyCode::Enter]).await;
    app.detail = None;
    let screen = rendered(&mut app);
    let badge = line_of(&screen, " Blocked  SYM-1");
    assert_eq!(
        line_of(&screen, "Blocked: dependency SYM-0 failed"),
        badge + 1,
        "{screen}"
    );
    app.view = View::Detail;
    let screen = rendered(&mut app);
    for internal in [
        "dispatchability",
        "coverage=",
        "reset_anomaly",
        "route",
        "journal_state",
    ] {
        assert!(
            !screen.contains(internal),
            "unexpected {internal} in\n{screen}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn usage_view_colours_budgets_and_shows_fallback_and_cooldown() -> Result<()> {
    let (_dir, paths, mut app) = app_with_tasks(&["Example task"]).await?;
    let id = app.tasks[0].task.id.clone();
    app.tasks[0].journal = Some(fixture_journal(&app.tasks[0]));
    let view = &mut app.tasks[0];
    view.task.provider = Some(serde_json::from_value(json!("codex"))?);
    view.budgets = vec![
        serde_json::from_value(json!({
            "name": "task_turns", "enforcement": "enforced",
            "limit": 100, "used": 85, "unit": "turns"
        }))?,
        serde_json::from_value(json!({
            "name": "task_execution_time", "enforcement": "enforced",
            "limit": 100, "used": 100, "unit": "seconds"
        }))?,
        serde_json::from_value(json!({
            "name": "advisory_token_budget", "enforcement": "advisory",
            "limit": 100000, "used": 68387, "unit": "tokens"
        }))?,
    ];
    view.fallback_decisions.push(serde_json::from_value(json!({
        "task_id": id,
        "generation": 1,
        "trigger_class": "rate_limited",
        "trigger_reason": "429 from provider",
        "primary_provider": "codex",
        "chosen_route": null,
        "excluded_candidates": [],
        "exhausted": true,
        "stop_reason": "no authorized alternative",
        "created_at": "2026-12-06T00:00:00Z"
    }))?);
    app.status
        .as_mut()
        .unwrap()
        .active_quota_cooldowns
        .push(serde_json::from_value(json!({
            "quota_group": "openai",
            "source_provider": "codex",
            "reason": "rate limited",
            "reset_at": null,
            "updated_at": "2026-12-06T00:00:00Z"
        }))?);
    app.detail = None;

    let screen = rendered(&mut app);
    assert!(screen.contains("(1 cooling down)") && screen.contains("tokens 68,387"));
    keys(&mut app, &paths, &[KeyCode::Char(' '), KeyCode::Char('u')]).await;
    app.detail = None;
    let terminal = draw_at(&mut app, 140, 30);
    let buffer = terminal.backend().buffer();
    let screen = rendered_at(&mut app, 140, 30);
    let budgets = line_of(&screen, "Budgets");
    let row = &screen.lines().nth(budgets).unwrap();
    for text in [
        "turns 85/100",
        "time 1m 40s/1m 40s",
        "tokens 68,387/100,000 (advisory)",
    ] {
        assert!(row.contains(text), "missing {text} in {row}");
    }
    let colour_of = |text: &str| {
        let column = row.chars().collect::<Vec<_>>();
        let needle = text.chars().collect::<Vec<_>>();
        let start = column
            .windows(needle.len())
            .position(|w| w == needle)
            .unwrap();
        buffer[(start as u16, budgets as u16)].fg
    };
    assert_eq!(colour_of("85/100"), Color::Yellow);
    assert_eq!(colour_of("1m 40s/1m 40s"), Color::Red);
    assert!(screen.contains("Tokens  68,387"), "{screen}");
    assert!(screen.contains("No fallback left after codex: no authorized alternative"));
    assert!(screen.contains("Cooling down: codex (rate limited)"));
    Ok(())
}

#[tokio::test]
async fn fixture_service_survives_app_exit_and_views_agree_with_cli_json() -> Result<()> {
    let dir = tempdir()?;
    let mut paths = ProjectPaths::resolve(Some(dir.path().join("state")))?;
    paths.workflow_path = local_workflow::write_test_workflow(dir.path());
    let id = create(&paths, "Fixture task".into(), "Fixture description".into()).await?;
    let service = tokio::spawn(run_service(
        paths.clone(),
        paths.workflow_path.clone(),
        Some(TestWorkerMode::Hold),
        None,
    ));
    let result = async {
        let deadline = Instant::now() + Duration::from_secs(10);
        let cli_status = loop {
            if let Ok(status) = read_status(&paths).await
                && status.service_running
                && status.counts.active == 1
            {
                break serde_json::to_value(status)?;
            }
            ensure!(
                Instant::now() < deadline && !service.is_finished(),
                "fixture task did not reach Running"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        let cli_list = serde_json::to_value(list_tasks(&paths, None).await?)?;
        let cli_detail = serde_json::to_value(show_task(&paths, id.to_string()).await?)?;
        let mut app = App::default();
        app.refresh(&paths).await?;
        let status = app.status.as_ref().unwrap();
        assert_eq!(json!(status.counts.active), cli_status["counts"]["active"]);
        assert_eq!(json!(status.counts.queued), cli_status["counts"]["queued"]);
        let rows = cli_list["tasks"].as_array().unwrap();
        assert_eq!(app.tasks.len(), rows.len());
        for (task, row) in app.tasks.iter().zip(rows) {
            assert_eq!(json!(task.task.id), row["task"]["id"]);
            assert_eq!(json!(task.task.state), row["task"]["state"]);
            assert_eq!(json!(task.journal_state), row["journal_state"]);
        }
        let detail = app.detail.as_ref().unwrap();
        assert_eq!(json!(detail.task.id), cli_detail["task"]["id"]);
        assert_eq!(json!(detail.journal_state), cli_detail["journal_state"]);
        let screen = rendered(&mut app);
        for text in [
            "● online",
            "1 running | 0 needs you | 0 queued | 0 done",
            "├ Running 1",
        ] {
            assert!(screen.contains(text), "missing {text} in\n{screen}");
        }

        for quit in [
            KeyEvent::new(KeyCode::Char('q'), KeyModifiers::NONE),
            KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL),
        ] {
            let mut terminal = Terminal::new(TestBackend::new(120, 28))?;
            app_loop(&paths, &mut terminal, |_| Ok(Some(Event::Key(quit)))).await?;
            let after = read_status(&paths).await?;
            assert!(after.service_running);
            assert_eq!(after.counts.active, 1);
            assert!(!service.is_finished());
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;

    if result.is_ok() {
        run_stop(&paths, "fixture teardown".into(), true).await?;
        tokio::time::timeout(Duration::from_secs(10), service).await???;
    } else {
        service.abort();
    }
    result
}

#[tokio::test]
async fn silent_service_times_out_task_creation() -> Result<()> {
    let dir = tempdir()?;
    let paths = ProjectPaths::resolve(Some(dir.path().join("state")))?;
    paths.ensure_dirs()?;
    let listener = UnixListener::bind(&paths.socket_path)?;
    let mut app = App {
        dialog: Dialog::Create {
            title: "New task".into(),
            description: String::new(),
            editing_description: false,
        },
        ..App::default()
    };
    let accept_request = async {
        let (stream, _) = listener.accept().await?;
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        stream.read_line(&mut line).await?;
        // Keep the connection open without sending a reply until the action finishes.
        Ok::<_, anyhow::Error>((stream, serde_json::from_str::<IpcRequest>(&line)?))
    };

    let key = KeyEvent::new(KeyCode::F(2), KeyModifiers::NONE);
    let (accepted, refresh) = tokio::time::timeout(IPC_DEADLINE + IPC_DEADLINE, async {
        tokio::join!(accept_request, app.handle_key(&paths, key))
    })
    .await?;
    assert!(matches!(accepted?.1, IpcRequest::TaskAdd { .. }));
    assert!(refresh);
    assert!(rendered(&mut app).contains("Timed out; the request may still have applied"));
    Ok(())
}

#[tokio::test]
async fn actions_issue_the_same_ipc_as_cli_commands() -> Result<()> {
    let dir = tempdir()?;
    let paths = ProjectPaths::resolve(Some(dir.path().join("state")))?;
    run_async_cli(Cli::try_parse_from([
        "symphony",
        "--state-dir",
        paths.state_dir.to_str().unwrap(),
        "run",
        "--review",
        "Existing draft",
    ])?)
    .await?;
    let mut app = App::default();
    app.refresh(&paths).await?;
    let task = app.selected().unwrap().clone();
    let id = task.task.id.clone();
    let id_string = id.to_string();
    let revision = task.task.revision.to_string();

    let listener = UnixListener::bind(&paths.socket_path)?;
    let server = tokio::spawn(async move {
        let mut received = Vec::new();
        for _ in 0..12 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            received.push(serde_json::from_str::<IpcRequest>(&line).unwrap());
            let mut response =
                serde_json::to_vec(&IpcResponse::err("fixture", false, "exact message")).unwrap();
            response.push(b'\n');
            stream.write_all(&response).await.unwrap();
        }
        received
    });

    let calls = async {
        for result in [
            create(&paths, "New task".into(), "First\nSecond".into()).await,
            prioritize(&paths, &task, 2).await,
            cancel(&paths, id.clone()).await,
            retry(&paths, id.clone()).await,
            edit(
                &paths,
                id,
                EditTaskInput {
                    title: Some("Edited".into()),
                    description: Some("New body".into()),
                    priority: Some(2),
                    expected_revision: Some(task.task.revision),
                    ..EditTaskInput::default()
                },
            )
            .await,
        ] {
            assert_eq!(result.unwrap_err().to_string(), "fixture: exact message");
        }
        assert!(
            app.handle_key(
                &paths,
                KeyEvent::new(KeyCode::Char('s'), KeyModifiers::NONE)
            )
            .await
        );
        assert_eq!(app.notice, "fixture: exact message");
        let commands: [&[&str]; 6] = [
            &[
                "add",
                "--title",
                "New task",
                "--description",
                "First\nSecond",
            ],
            &[
                "priority",
                &id_string,
                "2",
                "--expected-revision",
                &revision,
            ],
            &["cancel", &id_string],
            &["retry", &id_string],
            &[
                "edit",
                &id_string,
                "--title",
                "Edited",
                "--description",
                "New body",
                "--priority",
                "2",
                "--expected-revision",
                &revision,
            ],
            &["start", &id_string, "--expected-revision", &revision],
        ];
        for args in commands {
            let cli =
                Cli::try_parse_from(["symphony", "task"].into_iter().chain(args.iter().copied()))?;
            let Command::Task { action } = cli.command else {
                unreachable!()
            };
            assert_eq!(
                run_task_action(&paths, action)
                    .await
                    .unwrap_err()
                    .to_string(),
                "fixture: exact message"
            );
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::time::timeout(Duration::from_secs(5), calls).await??;
    let requests = tokio::time::timeout(Duration::from_secs(5), server).await??;
    for (index, (request, operation)) in requests
        .iter()
        .take(6)
        .zip([
            "task_add",
            "task_priority",
            "task_cancel",
            "task_retry",
            "task_edit",
            "task_start",
        ])
        .enumerate()
    {
        let tui = serde_json::to_value(request)?;
        assert_eq!(tui["op"], Value::String(operation.into()));
        assert_eq!(tui, serde_json::to_value(&requests[index + 6])?);
    }
    Ok(())
}

fn press(code: KeyCode) -> KeyEvent {
    KeyEvent::new(code, KeyModifiers::NONE)
}

async fn type_text(app: &mut App, paths: &ProjectPaths, text: &str) {
    for character in text.chars() {
        app.handle_key(paths, press(KeyCode::Char(character))).await;
    }
}

#[tokio::test]
async fn edit_form_cycles_fields_and_saves_through_task_edit() -> Result<()> {
    let dir = tempdir()?;
    let paths = ProjectPaths::resolve(Some(dir.path().join("state")))?;
    create(&paths, "Old title".into(), "Old body".into()).await?;
    let mut app = App::default();
    app.refresh(&paths).await?;
    let before = app.selected().unwrap().task.clone();

    app.handle_key(&paths, press(KeyCode::Char('e'))).await;
    let Dialog::Edit {
        title,
        priority,
        description,
        field,
        revision,
        ..
    } = &app.dialog
    else {
        panic!("`e` must open the edit form");
    };
    assert_eq!(
        (title.as_str(), priority.as_str(), description.as_str()),
        ("Old title", "", "Old body")
    );
    assert_eq!((*field, *revision), (EditField::Title, before.revision));
    assert!(rendered(&mut app).contains(&format!("Edit {}", before.identifier)));

    for _ in "title".chars() {
        app.handle_key(&paths, press(KeyCode::Backspace)).await;
    }
    type_text(&mut app, &paths, "name").await;
    // Enter on a single-line field advances; priority accepts only a digit 1–4.
    app.handle_key(&paths, press(KeyCode::Enter)).await;
    type_text(&mut app, &paths, "9x3").await;
    app.handle_key(&paths, press(KeyCode::Tab)).await;
    app.handle_key(&paths, press(KeyCode::Enter)).await;
    type_text(&mut app, &paths, "More").await;
    app.handle_key(&paths, press(KeyCode::BackTab)).await;
    let Dialog::Edit {
        title,
        priority,
        description,
        field,
        ..
    } = &app.dialog
    else {
        panic!("form must stay open while editing");
    };
    assert_eq!(
        (title.as_str(), priority.as_str(), description.as_str()),
        ("Old name", "3", "Old body\nMore")
    );
    assert_eq!(*field, EditField::Priority);

    assert!(app.handle_key(&paths, press(KeyCode::F(2))).await);
    assert!(matches!(app.dialog, Dialog::None));
    assert_eq!(app.notice, "Task updated");
    app.refresh(&paths).await?;
    let after = &app.selected().unwrap().task;
    assert_eq!(after.title, "Old name");
    assert_eq!(after.priority, Some(3));
    assert_eq!(after.description.as_deref(), Some("Old body\nMore"));
    assert_eq!(after.revision, before.revision + 1);

    // Esc leaves without saving.
    app.handle_key(&paths, press(KeyCode::Char('e'))).await;
    type_text(&mut app, &paths, " discarded").await;
    app.handle_key(&paths, press(KeyCode::Esc)).await;
    assert!(matches!(app.dialog, Dialog::None));
    app.refresh(&paths).await?;
    assert_eq!(app.selected().unwrap().task.title, "Old name");
    Ok(())
}

#[tokio::test]
async fn edit_refusal_keeps_form_open_and_shows_reason() -> Result<()> {
    let dir = tempdir()?;
    let mut paths = ProjectPaths::resolve(Some(dir.path().join("state")))?;
    paths.workflow_path = local_workflow::write_test_workflow(dir.path());
    create(&paths, "Running task".into(), String::new()).await?;
    let service = tokio::spawn(run_service(
        paths.clone(),
        paths.workflow_path.clone(),
        Some(TestWorkerMode::Hold),
        None,
    ));
    let result = async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !read_status(&paths)
            .await
            .is_ok_and(|status| status.service_running && status.counts.active == 1)
        {
            ensure!(
                Instant::now() < deadline && !service.is_finished(),
                "fixture task did not reach Running"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let mut app = App::default();
        app.refresh(&paths).await?;
        app.handle_key(&paths, press(KeyCode::Char('e'))).await;
        type_text(&mut app, &paths, " edited").await;
        assert!(app.handle_key(&paths, press(KeyCode::F(2))).await);
        assert!(
            app.notice
                .contains("cannot edit task while it is currently claimed or running"),
            "{}",
            app.notice
        );
        assert!(matches!(app.dialog, Dialog::Edit { .. }));
        assert!(rendered(&mut app).contains("cannot edit task while"));
        app.refresh(&paths).await?;
        assert_eq!(app.selected().unwrap().task.title, "Running task");
        Ok::<_, anyhow::Error>(())
    }
    .await;

    if result.is_ok() {
        run_stop(&paths, "fixture teardown".into(), true).await?;
        tokio::time::timeout(Duration::from_secs(10), service).await???;
    } else {
        service.abort();
    }
    result
}
