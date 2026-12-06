use std::fs;
use std::path::PathBuf;
use std::process::Command;

use symphony_core::WorkflowDigest;
use tempfile::tempdir;

fn repo_workflow_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("WORKFLOW.md")
}

fn symphony_bin() -> &'static str {
    env!("CARGO_BIN_EXE_symphony")
}

#[test]
fn cli_preflight_validates_example_workflow_text_and_json() {
    let workflow_path = repo_workflow_path();
    let expected_digest = WorkflowDigest::from_bytes(
        &fs::read(&workflow_path).expect("example WORKFLOW.md must be readable"),
    );

    let text_out = Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
        .args(["preflight", "--workflow"])
        .arg(&workflow_path)
        .output()
        .expect("failed to execute symphony preflight");
    assert!(
        text_out.status.success(),
        "expected success, stderr: {}",
        String::from_utf8_lossy(&text_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&text_out.stdout);
    assert!(stdout.contains("configuration-only"));
    assert!(stdout.contains("actual dispatch disabled"));
    assert!(stdout.contains(expected_digest.as_str()));
    assert!(stdout.contains("profile=symphony-worktree"));
    assert!(stdout.contains("workspace=enforced"));
    assert!(stdout.contains("destructive_commands=advisory"));

    let json_out = Command::new(symphony_bin())
        .env("SYMPHONY_NO_AUTOSTART", "1")
        .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
        .args(["preflight", "--workflow"])
        .arg(&workflow_path)
        .arg("--json")
        .output()
        .expect("failed to execute symphony preflight --json");
    assert!(
        json_out.status.success(),
        "expected json success, stderr: {}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let parsed: serde_json::Value =
        serde_json::from_slice(&json_out.stdout).expect("stdout must be valid JSON");
    assert_eq!(parsed["status"], "config_ok");
    assert_eq!(parsed["mode"], "configuration-only");
    assert_eq!(parsed["dispatch_enabled"], false);
    assert_eq!(parsed["provider_launched"], false);
    assert_eq!(parsed["project_mutated"], false);
    assert_eq!(parsed["workflow_digest_sha256"], expected_digest.as_str());
    assert_eq!(parsed["profile"], "symphony-worktree");
    assert_eq!(parsed["approval_policy"], "on-request");
    assert_eq!(
        parsed["providers"][0]["security"]["network"],
        serde_json::json!({"level": "advisory", "detail": "Network allowed, unrestricted"})
    );
    assert!(parsed["rendered_first_attempt_bytes"].as_u64().unwrap() > 0);
    assert!(parsed["rendered_retry_attempt_bytes"].as_u64().unwrap() > 0);
}

#[test]
fn cli_preflight_rejects_invalid_configs_and_templates() {
    let dir = tempdir().expect("tempdir");

    let cases: &[(&str, &str, &str)] = &[
        (
            "unknown_isolation.md",
            r#"---
isolation: custom
tracker:
  kind: local
workspace:
  root: /tmp/symphony-worktrees
  base_ref: refs/heads/main
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - [cargo, check]
---
{{ issue.title }}
"#,
            "isolation",
        ),
        (
            "mode_selector.md",
            r#"---
mode: supervised
tracker:
  kind: local
workspace:
  root: /tmp/symphony-worktrees
  base_ref: refs/heads/main
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
{{ issue.title }}
"#,
            "mode",
        ),
        (
            "ambiguous_base.md",
            r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-worktrees
  base_ref: main
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
{{ issue.title }}
"#,
            "ambiguous repository base",
        ),
        (
            "duplicate_key.md",
            r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-worktrees
  base_ref: refs/heads/main
codex:
  model: gpt-6.2-sol
  model: gpt-6-luna
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
{{ issue.title }}
"#,
            "duplicate",
        ),
        (
            "unexecuted_unknown_var.md",
            r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-worktrees
  base_ref: refs/heads/main
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
{{ issue.title }}
{% if attempt %}{{ issue.does_not_exist }}{% endif %}
"#,
            "issue.does_not_exist",
        ),
        (
            "unknown_filter.md",
            r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-worktrees
  base_ref: refs/heads/main
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
{{ issue.title | unknown_filter_xyz }}
"#,
            "unknown_filter_xyz",
        ),
    ];

    for (name, contents, expected_stderr) in cases {
        let path = dir.path().join(name);
        fs::write(&path, contents).expect("write fixture");

        let out = Command::new(symphony_bin())
            .env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home")
            .args(["preflight", "--workflow"])
            .arg(&path)
            .output()
            .expect("run symphony preflight");
        assert!(
            !out.status.success(),
            "expected failure for fixture `{name}`, got stdout: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8_lossy(&out.stderr).to_lowercase();
        assert!(
            stderr.contains(&expected_stderr.to_lowercase()),
            "fixture `{name}` stderr did not contain `{expected_stderr}`: {stderr}"
        );
    }
}
