use std::fs;
use std::path::{Path, PathBuf};

pub fn write_test_workflow(dir: &Path) -> PathBuf {
    let wf_path = dir.join("WORKFLOW.md");
    let content = r#"---
tracker:
  kind: local
  required_labels: []
workspace:
  root: /tmp/symphony-b2-worktrees
  base_ref: refs/heads/main
polling:
  interval_seconds: 30
agent:
  max_concurrent_agents: 2
  max_concurrent_agents_by_state:
    Open: 2
  max_turns: 4
  max_task_turns: 8
  max_failure_retries: 3
  retry_base_backoff_seconds: 10
  retry_max_backoff_seconds: 300
  inactivity_timeout_seconds: 300
  task_timeout_seconds: 3600
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
Task {{ issue.identifier }}: {{ issue.title }}
"#;
    fs::write(&wf_path, content).expect("write workflow");
    wf_path
}
