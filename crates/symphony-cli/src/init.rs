use std::fs;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use anyhow::{Context, Result, bail, ensure};

use crate::project::ProjectPaths;

const WORKFLOW_TEMPLATE: &str = r#"---
tracker:
  kind: local
  required_labels: []

workspace:
  # Directory for per-task Git worktrees (defaults under this project's state directory).
  root: __WORKSPACE_ROOT__
  base_ref: __BASE_REF__

polling:
  interval_seconds: 30

agent:
  max_concurrent_agents: 1
  max_concurrent_agents_by_state:
    Open: 1
  max_turns: 20
  max_task_turns: 20
  max_failure_retries: 3
  retry_base_backoff_seconds: 10
  retry_max_backoff_seconds: 300
  inactivity_timeout_seconds: 300
  task_timeout_seconds: 3600

providers:
  # Configure the provider(s) you use and set `authorized: true` before `symphony start`.
  # See README.md for codex, claude, opencode, and antigravity-acp examples.
  claude:
    command:
      - claude
    account_class: subscription
    model: sonnet
    authorized: false

routing:
  default_provider: claude

verification:
  # Replace with your project's build/test command(s) before running tasks.
  commands:
    - - /bin/sh
      - -c
      - "echo 'Configure verification.commands in WORKFLOW.md before running tasks' >&2; exit 1"
  timeout_seconds: 300
---
You are an autonomous Symphony worker executing a local Symphony task.

Task: {{ issue.identifier }} ({{ issue.id }}) — {{ issue.title }}
State: {{ issue.state }}
{% if issue.priority %}Priority: {{ issue.priority }}{% endif %}
{% if issue.description %}
Description:
{{ issue.description }}
{% endif %}
{% if issue.labels.size > 0 %}
Labels:
{% for label in issue.labels %}- {{ label }}
{% endfor %}{% endif %}
{% if issue.blockers.size > 0 %}
Dependencies:
{% for blocker in issue.blockers %}- {{ blocker.identifier }} ({{ blocker.id }}): {{ blocker.state }}{% if blocker.title %} — {{ blocker.title }}{% endif %}
{% endfor %}{% endif %}
{% if attempt %}
This is retry attempt #{{ attempt }}. Review prior changes in the worktree and resolve any remaining failure before requesting verification.
{% else %}
This is the initial attempt for this task.
{% endif %}
Work inside the assigned worktree. Ask before destructive operations, outside-project modifications, or system changes. Leave pushes and merges to the operator. Report `ready_for_review` once verification checks pass.
"#;

fn git_command(dir: &Path) -> Command {
    let mut command = Command::new("git");
    command
        .current_dir(dir)
        .env_clear()
        .envs(symphony_core::trusted_minimal_env(None, None))
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "user.name=Symphony",
            "-c",
            "user.email=symphony@localhost",
        ]);
    command
}

fn git(dir: &Path, args: &[&str]) -> Result<Output> {
    git_command(dir)
        .args(args)
        .output()
        .context("could not run Git")
}

fn checked(output: Output) -> Result<String> {
    ensure!(
        output.status.success(),
        "Git failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(String::from_utf8(output.stdout)?.trim_end().to_owned())
}

pub fn initialize(path: &Path, state_dir_override: Option<&Path>) -> Result<()> {
    fs::create_dir_all(path)?;
    let top = git(path, &["rev-parse", "--show-toplevel"])?;
    let root = if top.status.success() {
        PathBuf::from(checked(top)?)
    } else if String::from_utf8_lossy(&top.stderr).contains("not a git repository")
        && path
            .join(".git")
            .symlink_metadata()
            .is_err_and(|e| e.kind() == ErrorKind::NotFound)
    {
        path.to_owned()
    } else {
        bail!(
            "cannot open Git worktree: {}",
            String::from_utf8_lossy(&top.stderr).trim()
        );
    };
    // Serialize init callers without adding a lock file to an operator's repository.
    let lock = fs::File::open(&root)?;
    lock.lock()?;
    if git(&root, &["rev-parse", "--show-toplevel"])?
        .status
        .success()
    {
        println!("Git repository already exists.");
    } else {
        checked(git(&root, &["init", "-b", "main"])?)?;
        println!("Initialized Git repository.");
    }

    let workflow = root.join("WORKFLOW.md");
    let created = match workflow.symlink_metadata() {
        Ok(_) => false,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            let branch = git(&root, &["symbolic-ref", "--quiet", "HEAD"])?;
            let base = if branch.status.code() == Some(1) {
                checked(git(&root, &["rev-parse", "--verify", "HEAD"])?)?
            } else {
                checked(branch)?
            };
            let workspace_root =
                ProjectPaths::default_workspace_root_for_repo(&root, state_dir_override)?;
            let rendered = WORKFLOW_TEMPLATE
                .replacen(
                    "__WORKSPACE_ROOT__",
                    &serde_json::to_string(&workspace_root.to_string_lossy())?,
                    1,
                )
                .replacen("__BASE_REF__", &serde_json::to_string(&base)?, 1);
            let mut file = tempfile::NamedTempFile::new_in(&root)?;
            file.write_all(rendered.as_bytes())?;
            file.as_file().sync_all()?;
            match file.persist_noclobber(&workflow) {
                Ok(_) => true,
                Err(e) if e.error.kind() == ErrorKind::AlreadyExists => false,
                Err(e) => return Err(e.into()),
            }
        }
        Err(err) => return Err(err.into()),
    };
    if created {
        println!("Created WORKFLOW.md.");
    } else {
        ensure!(workflow.is_file(), "WORKFLOW.md exists and is not a file");
        println!("WORKFLOW.md already exists.");
    }

    if checked(git(&root, &["rev-list", "--all", "--max-count=1"])?)?.is_empty() {
        // Construct the root commit with a private index. The operator's index may
        // contain staged paths, including a staged WORKFLOW.md deleted from disk.
        let scratch = tempfile::tempdir()?;
        let initial_git = |args: &[&str]| -> Result<String> {
            checked(
                git_command(&root)
                    .env("GIT_INDEX_FILE", scratch.path().join("index"))
                    .args(args)
                    .output()?,
            )
        };
        if created {
            initial_git(&["add", "--force", "--", "WORKFLOW.md"])?;
            if checked(git(&root, &["ls-files", "--stage", "--", "WORKFLOW.md"])?)?.is_empty() {
                checked(git(&root, &["add", "--force", "--", "WORKFLOW.md"])?)?;
            }
        }
        initial_git(&[
            "commit",
            "--no-gpg-sign",
            "--allow-empty",
            "-m",
            "Initialize Symphony project",
        ])?;
        println!("Created initial commit.");
    } else {
        println!("Repository already has commits.");
    }
    Ok(())
}
