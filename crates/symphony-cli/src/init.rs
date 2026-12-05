use std::fs;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use anyhow::{Context, Result, bail, ensure};

const TEMPLATE: &str = include_str!("../../../WORKFLOW.md");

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

pub fn initialize(path: &Path) -> Result<()> {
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
            let mut file = tempfile::NamedTempFile::new_in(&root)?;
            file.write_all(
                TEMPLATE
                    .replacen(
                        "base_ref: refs/heads/main",
                        &format!("base_ref: {}", serde_json::to_string(&base)?),
                        1,
                    )
                    .as_bytes(),
            )?;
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
