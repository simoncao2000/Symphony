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

#[path = "../../tests/support/local_workflow.rs"]
mod local_workflow;

fn rendered(app: &mut App) -> String {
    let mut terminal = Terminal::new(TestBackend::new(120, 28)).unwrap();
    terminal.draw(|frame| render::draw(frame, app)).unwrap();
    terminal
        .backend()
        .buffer()
        .content
        .chunks(120)
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn renders_empty_and_offline_snapshot() -> Result<()> {
    let dir = tempdir()?;
    let paths = ProjectPaths::resolve(Some(dir.path().join("state")))?;
    let mut app = App::default();
    app.refresh(&paths).await?;
    let screen = rendered(&mut app);
    assert!(screen.contains("No tasks."));
    assert!(screen.contains("Service offline (last committed snapshot) | Running 0 | Queued 0"));
    Ok(())
}

#[tokio::test]
async fn renders_task_list_and_shared_detail_labels() -> Result<()> {
    let dir = tempdir()?;
    let paths = ProjectPaths::resolve(Some(dir.path().join("state")))?;
    create(
        &paths,
        "Example task".into(),
        "First line\nSecond line".into(),
    )
    .await?;
    let mut app = App::default();
    app.refresh(&paths).await?;
    prioritize(&paths, app.selected().unwrap(), 2).await?;
    app.refresh(&paths).await?;

    let view = app.detail.as_mut().unwrap();
    view.task.dispatchability = symphony_core::Dispatchability::Ineligible {
        reason: "waiting for review".into(),
    };
    view.exhausted_limits.push(serde_json::from_value(json!({
        "task_id": view.task.id,
        "identifier": view.task.identifier,
        "kind": "max_task_turns",
        "enforcement": "enforced",
        "reason": "turn allowance reached"
    }))?);
    view.exhausted_limits.push(serde_json::from_value(json!({
        "task_id": view.task.id,
        "identifier": view.task.identifier,
        "kind": "token_budget",
        "enforcement": "advisory",
        "reason": "token allowance reached"
    }))?);
    let screen = rendered(&mut app);
    for text in [
        "Tasks",
        "State",
        "Mode",
        "Provider",
        "SYM-1",
        "P2",
        "Task detail",
        "Example task",
        "journal_state:",
        "dispatchability: ineligible (waiting for review)",
        "First line",
        "Second line",
        "exhausted_limits:",
        "[enforced] max_task_turns:",
        "[advisory] token_budget:",
    ] {
        assert!(screen.contains(text), "missing {text} in\n{screen}");
    }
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
            "Service live | Running 1 | Queued 0",
            "Running",
            "usage:",
            "budgets:",
            "[enforced]",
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
