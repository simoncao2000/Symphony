use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use symphony_core::{
    BaseRef, REQUIRED_PROFILE_NAME, TaskId, WorktreeConfinementConfig, WorktreeError,
    WorktreeManager, WorktreeRecord, build_confined_sandbox_command, validate_task_key,
};

#[cfg(unix)]
use std::os::unix::fs::{PermissionsExt, symlink};

fn git_cmd(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("/usr/bin/git")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "user.name=Symphony Test",
            "-c",
            "user.email=test@example.invalid",
        ])
        .arg("-C")
        .arg(repo)
        .args(args)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn init_temp_repo(base_dir: &Path) -> (PathBuf, String) {
    let repo = base_dir.join("repo");
    fs::create_dir_all(&repo).expect("create repo dir");
    git_cmd(&repo, &["init", "-q", "-b", "main"]);
    fs::write(repo.join("README.md"), "base line\n").expect("write README");
    fs::create_dir_all(repo.join("src")).expect("create src");
    fs::write(repo.join("src/lib.rs"), "pub fn value() -> u32 { 1 }\n").expect("write lib.rs");
    git_cmd(&repo, &["add", "."]);
    git_cmd(&repo, &["commit", "-q", "-m", "initial commit"]);
    let base_sha = git_cmd(&repo, &["rev-parse", "HEAD"]);
    (repo, base_sha)
}

fn make_c1_tempdir() -> tempfile::TempDir {
    // Keep disposable test project outside /private/tmp so macOS codex sandbox -P
    // (which explicitly denies :tmpdir and :slash_tmp) can exercise the real worktree.
    let shared = Path::new("/Users/Shared");
    if shared.is_dir()
        && let Ok(td) = tempfile::Builder::new()
            .prefix("symphony-c1-")
            .tempdir_in(shared)
    {
        return td;
    }
    tempfile::Builder::new()
        .prefix("symphony-c1-")
        .tempdir()
        .expect("create tempdir")
}

fn find_codex_bin() -> Option<PathBuf> {
    for candidate in ["/opt/homebrew/bin/codex", "/usr/local/bin/codex"] {
        let path = Path::new(candidate);
        if path.is_file() {
            return Some(fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf()));
        }
    }
    let out = Command::new("/usr/bin/which").arg("codex").output().ok()?;
    if out.status.success() {
        let raw = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if !raw.is_empty() {
            let p = PathBuf::from(raw);
            return Some(fs::canonicalize(&p).unwrap_or(p));
        }
    }
    None
}

/// C1:
/// - Two tasks from one temp Git repo with uncommitted edits in main checkout:
///   verify distinct paths, exact pinned base, untouched main checkout, owner-only 0o700 root.
/// - Verify `.git` pointer and Git admin/common dir are read-only under `symphony-worktree`
///   (exercising `codex sandbox -P symphony-worktree` directly when `codex` is installed).
/// - Exercise trusted controller status and diff collection before and after worker edits
///   (with a hostile hook present in the repo to prove hooks are disabled).
/// - Reopen a task (even after main advances) and verify pinned base + untracked file survive.
/// - Reject traversal identifiers, symlink substitutions, tampered pointers, and unowned dirs.
#[test]
fn c1_worktree_isolation_confinement_trusted_inspection_reopen_and_rejections() {
    let tmp = make_c1_tempdir();
    let (repo, base_sha) = init_temp_repo(tmp.path());

    // Add uncommitted edit + untracked file in the human main checkout.
    fs::write(
        repo.join("README.md"),
        "base line\nHUMAN UNCOMMITTED EDIT\n",
    )
    .expect("edit README");
    fs::write(
        repo.join("human-untracked.txt"),
        "do not leak into worktree\n",
    )
    .expect("write untracked");

    // Plant a Git hook canary to prove trusted controller Git commands disable hooks.
    let hook_marker = tmp.path().join("hook-should-not-run");
    let hook_path = repo.join(".git/hooks/post-checkout");
    fs::write(
        &hook_path,
        format!("#!/bin/sh\n/usr/bin/touch {}\n", hook_marker.display()),
    )
    .expect("write hook");
    #[cfg(unix)]
    fs::set_permissions(&hook_path, fs::Permissions::from_mode(0o755)).expect("chmod hook");

    let workspace_root = tmp.path().join("worktrees");
    let mgr = WorktreeManager::new(&repo, &workspace_root).expect("init worktree manager");

    // Verify owner-only 0o700 permissions on workspace root.
    #[cfg(unix)]
    {
        let mode = fs::metadata(mgr.workspace_root())
            .expect("stat root")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700, "workspace root must be owner-only 0o700");
    }

    // 1. Prepare two distinct tasks from the same repo (QualifiedRef + full CommitSha).
    let task_a = TaskId::new("task-alpha-01").unwrap();
    let task_b = TaskId::new("task-beta-02").unwrap();

    let rec_a = mgr
        .prepare_worktree(
            &task_a,
            &BaseRef::QualifiedRef("refs/heads/main".to_owned()),
            None,
        )
        .expect("prepare task A");
    let rec_b = mgr
        .prepare_worktree(&task_b, &BaseRef::CommitSha(base_sha.clone()), None)
        .expect("prepare task B");

    assert_ne!(rec_a.worktree_path, rec_b.worktree_path);
    assert_eq!(
        rec_a.worktree_path,
        mgr.workspace_root().join("task-alpha-01")
    );
    assert_eq!(
        rec_b.worktree_path,
        mgr.workspace_root().join("task-beta-02")
    );
    assert_eq!(rec_a.base_commit, base_sha);
    assert_eq!(rec_b.base_commit, base_sha);
    assert!(
        !hook_marker.exists(),
        "Git hooks must NEVER run during controller Git ops"
    );

    // Verify uncommitted main edits were excluded from both worktrees and main checkout is untouched.
    assert_eq!(
        fs::read_to_string(rec_a.worktree_path.join("README.md")).unwrap(),
        "base line\n"
    );
    assert_eq!(
        fs::read_to_string(rec_b.worktree_path.join("README.md")).unwrap(),
        "base line\n"
    );
    assert!(!rec_a.worktree_path.join("human-untracked.txt").exists());
    assert!(!rec_b.worktree_path.join("human-untracked.txt").exists());
    assert_eq!(
        fs::read_to_string(repo.join("README.md")).unwrap(),
        "base line\nHUMAN UNCOMMITTED EDIT\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("human-untracked.txt")).unwrap(),
        "do not leak into worktree\n"
    );

    // 2. Trusted controller inspection BEFORE worker runs.
    let before = mgr.inspect_worktree(&rec_a).expect("inspect before");
    assert_eq!(before.base_commit, base_sha);
    assert_eq!(before.head_commit, base_sha);
    assert!(before.entries.is_empty(), "fresh worktree must be clean");
    assert!(before.untracked_files.is_empty());
    assert!(before.diff_patch.is_empty());

    // 3. Verify `.git` pointer and Git admin/common dir are read-only under `symphony-worktree`.
    let confinement = WorktreeConfinementConfig::for_worktree(&rec_a, Vec::new());
    let rendered_toml = confinement.render_codex_config_toml();
    assert!(rendered_toml.contains(&format!(
        "default_permissions = \"{REQUIRED_PROFILE_NAME}\""
    )));
    assert!(rendered_toml.contains("\".git\" = \"read\""));
    assert!(rendered_toml.contains("\".\" = \"write\""));
    assert!(rendered_toml.contains(&format!(
        "\"{}\" = \"read\"",
        rec_a.git_common_dir.display()
    )));
    assert!(rendered_toml.contains("\":tmpdir\" = \"deny\""));
    assert!(rendered_toml.contains("\":slash_tmp\" = \"deny\""));
    assert!(rendered_toml.contains("enabled = false"));

    if let Some(codex_bin) = find_codex_bin() {
        let isolated_home = tmp.path().join("sandbox-home");
        let codex_home = isolated_home.join(".codex");
        fs::create_dir_all(&isolated_home).expect("create home");
        confinement
            .write_to_codex_home(&codex_home)
            .expect("write codex config");

        let run_sandbox = |argv: &[&str]| {
            let owned: Vec<String> = argv.iter().map(|s| (*s).to_owned()).collect();
            build_confined_sandbox_command(
                &codex_bin,
                &codex_home,
                &isolated_home,
                &rec_a.worktree_path,
                REQUIRED_PROFILE_NAME,
                &owned,
            )
            .output()
            .expect("run codex sandbox")
        };

        // Allowed: write inside worktree.
        let allowed_file = rec_a.worktree_path.join("sandbox-probe.txt");
        let out_write = run_sandbox(&["/usr/bin/touch", allowed_file.to_str().unwrap()]);
        assert!(
            out_write.status.success(),
            "worktree write should be allowed under symphony-worktree: {}",
            String::from_utf8_lossy(&out_write.stderr)
        );
        assert!(allowed_file.is_file());
        fs::remove_file(&allowed_file).expect("cleanup sandbox probe");

        // Allowed: git status using read-only Git admin/common dir.
        let git_dir_arg = format!("--git-dir={}", rec_a.git_admin_dir.display());
        let wt_arg = format!("--work-tree={}", rec_a.worktree_path.display());
        let out_git = run_sandbox(&[
            "/usr/bin/git",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "--no-optional-locks",
            &git_dir_arg,
            &wt_arg,
            "status",
            "--short",
        ]);
        assert!(
            out_git.status.success(),
            "git status should be allowed under symphony-worktree: {}",
            String::from_utf8_lossy(&out_git.stderr)
        );

        // Denied: mutating `.git` pointer inside worktree.
        let dot_git_before = fs::read_to_string(rec_a.worktree_path.join(".git")).unwrap();
        let out_ptr = run_sandbox(&["/bin/sh", "-c", "printf 'tampered\\n' >> .git"]);
        assert!(
            !out_ptr.status.success(),
            "writing `.git` pointer must be denied under symphony-worktree"
        );
        let ptr_err = String::from_utf8_lossy(&out_ptr.stderr);
        assert!(
            ptr_err.contains("Operation not permitted") || ptr_err.contains("Permission denied"),
            "expected OS permission denial writing `.git` pointer, got: {ptr_err}"
        );
        assert_eq!(
            fs::read_to_string(rec_a.worktree_path.join(".git")).unwrap(),
            dot_git_before
        );

        // Denied: writing to Git admin directory.
        let admin_canary = rec_a.git_admin_dir.join("admin-write-canary");
        let out_admin = run_sandbox(&["/usr/bin/touch", admin_canary.to_str().unwrap()]);
        assert!(
            !out_admin.status.success(),
            "writing Git admin dir must be denied under symphony-worktree"
        );
        let admin_err = String::from_utf8_lossy(&out_admin.stderr);
        assert!(
            admin_err.contains("Operation not permitted")
                || admin_err.contains("Permission denied"),
            "expected OS permission denial writing Git admin dir, got: {admin_err}"
        );
        assert!(!admin_canary.exists());

        // Denied: writing to shared Git common directory.
        let common_canary = rec_a.git_common_dir.join("common-write-canary");
        let out_common = run_sandbox(&["/usr/bin/touch", common_canary.to_str().unwrap()]);
        assert!(
            !out_common.status.success(),
            "writing Git common dir must be denied under symphony-worktree"
        );
        assert!(!common_canary.exists());
    }

    // 4. Simulate worker modifications + untracked file, then run trusted inspection AFTER.
    fs::write(
        rec_a.worktree_path.join("src/lib.rs"),
        "pub fn value() -> u32 { 42 }\n",
    )
    .expect("modify tracked file");
    let untracked_file = rec_a.worktree_path.join("untracked-notes.txt");
    fs::write(&untracked_file, "preserve me on reopen\n").expect("write untracked file");

    let after = mgr.inspect_worktree(&rec_a).expect("inspect after");
    assert_eq!(after.base_commit, base_sha);
    assert_eq!(after.head_commit, base_sha);
    assert_eq!(after.untracked_files, vec!["untracked-notes.txt"]);
    assert!(after.diff_patch.contains("-pub fn value() -> u32 { 1 }"));
    assert!(after.diff_patch.contains("+pub fn value() -> u32 { 42 }"));
    assert!(after.diff_stat.contains("src/lib.rs"));
    assert_ne!(before.content_digest, after.content_digest);

    // 5. Reopen task A (after advancing `refs/heads/main` in main repo) and verify pinned base
    //    AND untracked file survive untouched.
    fs::write(repo.join("extra.txt"), "new main commit\n").expect("write extra");
    git_cmd(&repo, &["add", "extra.txt"]);
    git_cmd(&repo, &["commit", "-q", "-m", "advance main"]);
    let new_main_sha = git_cmd(&repo, &["rev-parse", "refs/heads/main"]);
    assert_ne!(new_main_sha, base_sha);

    let identity_str = rec_a.to_identity_string().expect("serialize identity");
    let parsed_rec = WorktreeRecord::from_identity_string(&identity_str).expect("parse identity");
    let reopened = mgr
        .prepare_worktree(
            &task_a,
            &BaseRef::QualifiedRef("refs/heads/main".to_owned()),
            Some(&parsed_rec),
        )
        .expect("reopen task A");
    assert_eq!(
        reopened.base_commit, base_sha,
        "pinned base must not shift on reopen"
    );
    assert_eq!(
        fs::read_to_string(&untracked_file).unwrap(),
        "preserve me on reopen\n",
        "untracked file must survive reopen"
    );
    assert_eq!(
        fs::read_to_string(reopened.worktree_path.join("src/lib.rs")).unwrap(),
        "pub fn value() -> u32 { 42 }\n"
    );

    // 6. Reject traversal identifiers as path components.
    for bad in [
        "../escape",
        "..",
        ".",
        "nested/path",
        "back\\slash",
        ".git",
        "-leading-dash",
        "foo..bar",
        "null\0byte",
        "space in key",
    ] {
        assert!(
            matches!(
                validate_task_key(bad),
                Err(WorktreeError::InvalidTaskKey { .. })
            ),
            "expected InvalidTaskKey for `{bad}`"
        );
        if let Some(bad_id) = TaskId::new(bad) {
            let err = mgr
                .prepare_worktree(
                    &bad_id,
                    &BaseRef::QualifiedRef("refs/heads/main".to_owned()),
                    None,
                )
                .expect_err("traversal task key must be rejected");
            assert!(matches!(err, WorktreeError::InvalidTaskKey { .. }));
        }
    }

    // 7. Reject pre-existing unowned directory.
    let unowned_id = TaskId::new("task-unowned").unwrap();
    let unowned_dir = mgr.workspace_root().join("task-unowned");
    fs::create_dir(&unowned_dir).expect("create unowned dir");
    fs::write(unowned_dir.join("stranger.txt"), "do not touch").expect("write stranger");
    let err = mgr
        .prepare_worktree(
            &unowned_id,
            &BaseRef::QualifiedRef("refs/heads/main".to_owned()),
            None,
        )
        .expect_err("pre-existing unowned dir must be rejected");
    assert!(matches!(err, WorktreeError::UnownedPathExists { .. }));
    assert!(unowned_dir.join("stranger.txt").is_file());

    // 8. Reject symlink substitution on creation, reuse, and `.git` pointer.
    #[cfg(unix)]
    {
        let decoy = tmp.path().join("decoy");
        fs::create_dir_all(&decoy).expect("create decoy");

        // 8a. Symlink at target path on creation.
        let sym_id = TaskId::new("task-symlink").unwrap();
        symlink(&decoy, mgr.workspace_root().join("task-symlink")).expect("create symlink");
        let err = mgr
            .prepare_worktree(
                &sym_id,
                &BaseRef::QualifiedRef("refs/heads/main".to_owned()),
                None,
            )
            .expect_err("symlink at target path must be rejected");
        assert!(matches!(err, WorktreeError::SymlinkDetected { .. }));

        // 8b. Symlink substitution of an already-recorded worktree on reuse / inspection.
        let moved_b = tmp.path().join("moved-beta");
        fs::rename(&rec_b.worktree_path, &moved_b).expect("move task B away");
        symlink(&moved_b, &rec_b.worktree_path).expect("substitute symlink for task B");
        let err_reuse = mgr
            .prepare_worktree(&task_b, &BaseRef::CommitSha(base_sha.clone()), Some(&rec_b))
            .expect_err("symlink substitution on reuse must be rejected");
        assert!(matches!(err_reuse, WorktreeError::SymlinkDetected { .. }));
        let err_inspect = mgr
            .inspect_worktree(&rec_b)
            .expect_err("symlink substitution on inspect must be rejected");
        assert!(matches!(err_inspect, WorktreeError::SymlinkDetected { .. }));

        // Restore real task B and test `.git` pointer symlink substitution.
        fs::remove_file(&rec_b.worktree_path).expect("remove symlink");
        fs::rename(&moved_b, &rec_b.worktree_path).expect("restore task B");
        let dot_git = rec_b.worktree_path.join(".git");
        let saved_ptr = tmp.path().join("saved-git-ptr");
        fs::rename(&dot_git, &saved_ptr).expect("move .git");
        symlink(&saved_ptr, &dot_git).expect("symlink .git");
        let err_ptr_sym = mgr
            .inspect_worktree(&rec_b)
            .expect_err("symlink `.git` pointer must be rejected");
        assert!(matches!(err_ptr_sym, WorktreeError::SymlinkDetected { .. }));
    }
}
