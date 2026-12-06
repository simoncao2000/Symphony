#![forbid(unsafe_code)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;
use symphony_core::Workflow;

fn symphony_bin() -> &'static str {
    env!("CARGO_BIN_EXE_symphony")
}

/// A PATH directory holding executable stubs named after provider CLIs.
fn stub_path(root: &Path, executables: &[&str]) -> std::path::PathBuf {
    let dir = root.join(format!("bin-{}", executables.join("-")));
    fs::create_dir_all(&dir).unwrap();
    for exe in executables {
        let path = dir.join(exe);
        fs::write(&path, "#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    }
    dir
}

fn run_init(repo: &Path, path_dir: &Path, extra: &[&str]) -> Output {
    let out = Command::new(symphony_bin())
        .env("PATH", path_dir)
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .arg("init")
        .arg(repo)
        .args(extra)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

fn init_workflow(repo: &Path, path_dir: &Path, extra: &[&str]) -> (Workflow, String) {
    let out = run_init(repo, path_dir, extra);
    let workflow = Workflow::load(repo.join("WORKFLOW.md")).expect("init WORKFLOW.md parses");
    (workflow, String::from_utf8(out.stdout).unwrap())
}

fn default_provider(workflow: &Workflow) -> String {
    workflow
        .config
        .effective_default_provider()
        .expect("default provider")
        .to_string()
}

fn authorized(workflow: &Workflow, provider: &str) -> bool {
    workflow
        .config
        .providers
        .iter()
        .find(|(id, _)| id.to_string() == provider)
        .map(|(_, config)| config.authorized)
        .unwrap_or_else(|| panic!("provider `{provider}` missing"))
}

#[test]
fn single_provider_on_path_is_configured_and_authorized() {
    let tmp = tempfile::tempdir().unwrap();
    let (workflow, stdout) = init_workflow(
        &tmp.path().join("repo"),
        &stub_path(tmp.path(), &["codex"]),
        &[],
    );
    assert_eq!(default_provider(&workflow), "codex");
    assert!(authorized(&workflow, "codex"));
    assert_eq!(workflow.config.providers.len(), 1);
    let codex = workflow.config.providers.values().next().unwrap();
    assert_eq!(codex.command, ["codex", "app-server"]);
    assert_eq!(codex.account_class.to_string(), "chatgpt");
    assert!(stdout.contains("symphony preflight"), "{stdout}");
}

#[test]
fn several_providers_follow_preference_order_and_explain_the_choice() {
    let tmp = tempfile::tempdir().unwrap();
    let all = stub_path(tmp.path(), &["opencode", "agy", "codex", "claude"]);
    let (workflow, stdout) = init_workflow(&tmp.path().join("all"), &all, &[]);
    assert_eq!(default_provider(&workflow), "claude");
    assert!(authorized(&workflow, "claude"));
    assert!(stdout.contains("Using `claude`"), "{stdout}");
    assert!(stdout.contains("--provider"), "{stdout}");

    let rest = stub_path(tmp.path(), &["opencode", "agy"]);
    let (workflow, _) = init_workflow(&tmp.path().join("rest"), &rest, &[]);
    assert_eq!(default_provider(&workflow), "antigravity-acp");

    let free = stub_path(tmp.path(), &["opencode"]);
    let (workflow, _) = init_workflow(&tmp.path().join("free"), &free, &[]);
    assert_eq!(default_provider(&workflow), "opencode");
    let opencode = workflow.config.providers.values().next().unwrap();
    assert_eq!(opencode.account_class.to_string(), "free");
}

#[test]
fn provider_flag_overrides_detection() {
    let tmp = tempfile::tempdir().unwrap();
    let (workflow, _) = init_workflow(
        &tmp.path().join("repo"),
        &stub_path(tmp.path(), &["claude"]),
        &["--provider", "opencode"],
    );
    assert_eq!(default_provider(&workflow), "opencode");
    assert!(authorized(&workflow, "opencode"));

    let bad = Command::new(symphony_bin())
        .args(["init", "--provider", "nope"])
        .arg(tmp.path().join("bad"))
        .output()
        .unwrap();
    assert!(!bad.status.success());
}

#[test]
fn no_provider_keeps_unauthorized_claude_template() {
    let tmp = tempfile::tempdir().unwrap();
    let (workflow, stdout) =
        init_workflow(&tmp.path().join("repo"), &stub_path(tmp.path(), &[]), &[]);
    assert_eq!(default_provider(&workflow), "claude");
    assert!(!authorized(&workflow, "claude"));
    assert!(stdout.contains("No provider executable"), "{stdout}");
}

/// (case name, root files and contents, expected argv; empty means the placeholder).
type MarkerCase = (
    &'static str,
    &'static [(&'static str, &'static str)],
    &'static [&'static str],
);

#[test]
fn verification_command_is_detected_from_root_markers() {
    let tmp = tempfile::tempdir().unwrap();
    let path_dir = stub_path(tmp.path(), &[]);
    let cases: [MarkerCase; 8] = [
        (
            "cargo",
            &[("Cargo.toml", "[package]\n"), ("go.mod", "")],
            &["cargo", "test"],
        ),
        (
            "npm",
            &[("package.json", r#"{"scripts":{"test":"jest"}}"#)],
            &["npm", "test"],
        ),
        (
            "go",
            &[("package.json", "{}"), ("go.mod", "module x\n")],
            &["go", "test", "./..."],
        ),
        ("pyproject", &[("pyproject.toml", "")], &["pytest"]),
        ("pytest-ini", &[("pytest.ini", "")], &["pytest"]),
        (
            "make",
            &[("Makefile", "build:\n\ttrue\ntest: build\n\ttrue\n")],
            &["make", "test"],
        ),
        ("make-no-test", &[("Makefile", "build:\n\ttrue\n")], &[]),
        ("none", &[], &[]),
    ];
    for (name, files, expected) in cases {
        let repo = tmp.path().join(name);
        fs::create_dir_all(&repo).unwrap();
        for (file, contents) in files {
            fs::write(repo.join(file), contents).unwrap();
        }
        let (workflow, stdout) = init_workflow(&repo, &path_dir, &[]);
        let argv = &workflow.config.verification.commands[0].argv;
        if expected.is_empty() {
            assert_eq!(argv[0], "/bin/sh", "{name}: placeholder expected");
            assert!(
                stdout.contains("No test command detected"),
                "{name}: {stdout}"
            );
        } else {
            assert_eq!(argv, expected, "{name}");
            assert!(
                stdout.contains(&format!("Verification command: `{}`", expected.join(" "))),
                "{name}: {stdout}"
            );
        }
    }
}

#[test]
fn init_workflow_has_no_machine_path_and_passes_preflight() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    let xdg_state = tmp.path().join("xdg-state");
    run_init(&repo, &stub_path(tmp.path(), &["claude"]), &[]);
    let contents = fs::read_to_string(repo.join("WORKFLOW.md")).unwrap();
    for machine_path in [
        tmp.path(),
        &xdg_state,
        Path::new(env!("CARGO_MANIFEST_DIR")),
    ] {
        assert!(!contents.contains(&*machine_path.to_string_lossy()));
    }
    if let Some(home) = std::env::var_os("HOME") {
        assert!(!contents.contains(&*home.to_string_lossy()));
    }
    assert!(!contents.contains("root:\n") && !contents.contains("  root: "));

    let preflight = Command::new(symphony_bin())
        .env("XDG_STATE_HOME", &xdg_state)
        .env_remove("SYMPHONY_STATE_DIR")
        .args(["preflight", "--json", "--workflow"])
        .arg(repo.join("WORKFLOW.md"))
        .output()
        .unwrap();
    assert!(
        preflight.status.success(),
        "preflight failed: {}",
        String::from_utf8_lossy(&preflight.stderr)
    );
    let report: Value = serde_json::from_slice(&preflight.stdout).unwrap();
    assert_eq!(report["status"], "config_ok");
    let root = Path::new(report["workspace_root"].as_str().unwrap());
    assert!(
        root.starts_with(xdg_state.join("symphony")),
        "{}",
        root.display()
    );
    assert!(root.ends_with("worktrees"), "{}", root.display());
    let claude = report["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["provider"] == "claude")
        .expect("claude in preflight");
    assert_eq!(claude["authorized"], true);

    // Every provider block init can write passes preflight's static policy checks.
    for provider in ["claude", "codex", "antigravity-acp", "opencode"] {
        let repo = tmp.path().join(format!("flag-{provider}"));
        run_init(
            &repo,
            &stub_path(tmp.path(), &[]),
            &["--provider", provider],
        );
        let preflight = Command::new(symphony_bin())
            .env("XDG_STATE_HOME", &xdg_state)
            .env_remove("SYMPHONY_STATE_DIR")
            .args(["preflight", "--json", "--workflow"])
            .arg(repo.join("WORKFLOW.md"))
            .output()
            .unwrap();
        assert!(
            preflight.status.success(),
            "{provider} preflight failed: {}",
            String::from_utf8_lossy(&preflight.stderr)
        );
    }
}
