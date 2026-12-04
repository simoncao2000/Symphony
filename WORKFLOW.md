---
tracker:
  kind: local
  required_labels: []

workspace:
  root: /Users/Shared/symphony-worktrees
  base_ref: refs/heads/main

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

codex:
  command:
    - codex
    - app-server
    - --strict-config
    - --listen
    - stdio://
  account_class: chatgpt
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree

verification:
  commands:
    - - cargo
      - check
      - --workspace
      - --all-targets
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
