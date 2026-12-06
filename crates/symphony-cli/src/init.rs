use std::fs;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use anyhow::{Context, Result, bail, ensure};

const WORKFLOW_TEMPLATE: &str = r#"---
tracker:
  kind: local
  required_labels: []

workspace:
  # Task worktrees go to `<state-dir>/worktrees` unless you set `root: /absolute/path`.
  base_ref: __BASE_REF__

polling:
  interval_seconds: 30

agent:
  # max_concurrent_agents: omitted means one worker per 4 CPUs, at most 2.
  max_turns: 100
  max_task_turns: 100
  max_failure_retries: 3
  retry_base_backoff_seconds: 10
  retry_max_backoff_seconds: 300
  inactivity_timeout_seconds: 900
  task_timeout_seconds: 14400

providers:
__PROVIDERS__
routing:
  default_provider: __DEFAULT_PROVIDER__

verification:
__VERIFICATION__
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
{% if dependencies.size > 0 %}
Completed dependency handoffs:
{% for dependency in dependencies %}- {{ dependency.identifier }} ({{ dependency.id }}): {{ dependency.title }}{% if dependency.handoff %}
  Handoff: {{ dependency.handoff }}{% endif %}
{% endfor %}{% endif %}
{% if attempt %}
This is retry attempt #{{ attempt }}. Review prior changes in the worktree and resolve any remaining failure before requesting verification.
{% else %}
This is the initial attempt for this task.
{% endif %}
Work inside the assigned worktree. Ask before destructive operations, outside-project modifications, or system changes. Leave pushes and merges to the operator. Report `ready_for_review` once verification checks pass.
"#;

/// Providers `init` can configure, in the order preferred when several are on `PATH`:
/// (provider ID, executable, provider block written to WORKFLOW.md).
const PROVIDERS: [(&str, &str, &str); 4] = [
    (
        "claude",
        "claude",
        "  claude:\n    command: [claude]\n    account_class: subscription\n    model: sonnet\n",
    ),
    (
        "codex",
        "codex",
        "  codex:\n    command: [codex, app-server]\n    account_class: chatgpt\n    model: gpt-6.2-sol\n    effort: medium\n    profile: symphony-worktree\n",
    ),
    (
        "antigravity-acp",
        "agy",
        "  antigravity-acp:\n    command: [agy, acp]\n    account_class: oauth\n    model: gemini-4-neon\n",
    ),
    (
        "opencode",
        "opencode",
        "  opencode:\n    command: [opencode, acp]\n    account_class: free\n    model: opencode/deepseek-v4.1-flash-free\n",
    ),
];
/// `--provider` values, derived from `PROVIDERS` so the two cannot drift.
pub const PROVIDER_IDS: [&str; 4] = {
    let mut ids = [""; 4];
    let mut i = 0;
    while i < ids.len() {
        ids[i] = PROVIDERS[i].0;
        i += 1;
    }
    ids
};

const PLACEHOLDER_VERIFICATION: &str =
    "  # Replace with your project's build/test command(s) before running tasks.
  commands:
    - - /bin/sh
      - -c
      - \"echo 'Configure verification.commands in WORKFLOW.md before running tasks' >&2; exit 1\"";

fn on_path(executable: &str) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::env::var_os("PATH").is_some_and(|path| {
        std::env::split_paths(&path).any(|dir| {
            fs::metadata(dir.join(executable))
                .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
        })
    })
}

/// Chooses the provider block: the `--provider` flag, else the most preferred executable on
/// `PATH`. Detection only proves the executable exists, not that its login works.
fn provider_block(requested: Option<&str>) -> Result<(String, String)> {
    let chosen = match requested {
        Some(id) => Some(
            PROVIDERS
                .iter()
                .find(|(pid, _, _)| *pid == id)
                .with_context(|| format!("unknown provider `{id}`"))?,
        ),
        None => {
            let found: Vec<_> = PROVIDERS
                .iter()
                .filter(|(_, exe, _)| on_path(exe))
                .collect();
            if found.len() > 1 {
                let names: Vec<_> = found.iter().map(|(id, _, _)| *id).collect();
                println!(
                    "Found providers on PATH: {}. Using `{}`; choose another with `symphony init --provider <id>` (before WORKFLOW.md exists) or edit WORKFLOW.md.",
                    names.join(", "),
                    found[0].0
                );
            }
            found.first().copied()
        }
    };
    Ok(match chosen {
        Some((id, _, block)) => {
            println!(
                "Configured provider `{id}` (authorized). Run `symphony preflight` to check it; the provider's own login is checked when a task starts."
            );
            (format!("{block}    authorized: true\n"), (*id).to_owned())
        }
        None => {
            println!(
                "No provider executable (claude, codex, agy, opencode) found on PATH. WORKFLOW.md keeps an unauthorized `claude` entry: install a provider, then rerun with `--provider <id>` or edit WORKFLOW.md and set `authorized: true`."
            );
            (
                format!(
                    "  # Set `authorized: true` once this provider is installed and logged in.\n  # See README.md for codex, claude, opencode, and antigravity-acp examples.\n{}    authorized: false\n",
                    PROVIDERS[0].2
                ),
                "claude".to_owned(),
            )
        }
    })
}

/// Picks the verification command from root marker files (first match wins).
fn verification_block(root: &Path) -> String {
    let has_npm_test = || {
        fs::read(root.join("package.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .is_some_and(|pkg| pkg["scripts"]["test"].is_string())
    };
    let has_make_test = || {
        fs::read_to_string(root.join("Makefile"))
            .is_ok_and(|text| text.lines().any(|line| line.starts_with("test:")))
    };
    let command: Option<&[&str]> = if root.join("Cargo.toml").is_file() {
        Some(&["cargo", "test"])
    } else if has_npm_test() {
        Some(&["npm", "test"])
    } else if root.join("go.mod").is_file() {
        Some(&["go", "test", "./..."])
    } else if root.join("pyproject.toml").is_file() || root.join("pytest.ini").is_file() {
        Some(&["pytest"])
    } else if has_make_test() {
        Some(&["make", "test"])
    } else {
        None
    };
    match command {
        Some(argv) => {
            println!("Verification command: `{}`.", argv.join(" "));
            format!("  commands:\n    - [{}]", argv.join(", "))
        }
        None => {
            println!(
                "No test command detected. WORKFLOW.md has a failing placeholder: set verification.commands before running tasks."
            );
            PLACEHOLDER_VERIFICATION.to_owned()
        }
    }
}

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

pub fn initialize(path: &Path, provider: Option<&str>) -> Result<()> {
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
            let (providers, default_provider) = provider_block(provider)?;
            let rendered = WORKFLOW_TEMPLATE
                .replacen("__BASE_REF__", &serde_json::to_string(&base)?, 1)
                .replacen("__PROVIDERS__", providers.trim_end_matches('\n'), 1)
                .replacen("__DEFAULT_PROVIDER__", &default_provider, 1)
                .replacen("__VERIFICATION__", &verification_block(&root), 1);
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
        println!("WORKFLOW.md already exists; left unchanged.");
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
