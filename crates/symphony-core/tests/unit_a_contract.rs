use std::path::PathBuf;

use symphony_core::{
    AccountClass, AccountObservation, ApprovalPolicy, Attempt, AuthorizationError, Availability,
    BaseRef, CapabilityStatus, Issue, IssueBlocker, ModelCapability, ModelId, PromptError,
    ReasoningEffort, Workflow, WorkflowDigest, WorkflowError, authorize_discovery,
};

fn repo_workflow_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("WORKFLOW.md")
}

fn valid_workflow_with(front_matter_override: Option<&str>, body_override: Option<&str>) -> String {
    let front_matter = front_matter_override.unwrap_or(
        r#"tracker:
  kind: local
workspace:
  root: /tmp/symphony-worktrees
  base_ref: refs/heads/main
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
  approval_policy: on-request
verification:
  commands:
    - - cargo
      - check
"#,
    );
    let body = body_override.unwrap_or(
        r#"Issue {{ issue.identifier }}: {{ issue.title }}
{% for label in issue.labels %}[{{ label }}]{% endfor %}
{% for blocker in issue.blockers %}<{{ blocker.identifier }}:{{ blocker.state }}>{% endfor %}
{% if attempt %}retry={{ attempt }}{% else %}initial{% endif %}"#,
    );
    format!("---\n{front_matter}---\n{body}\n")
}

fn authorized_availability() -> Availability {
    Availability {
        provider: symphony_core::ProviderId::codex(),
        capabilities: symphony_core::ProviderCapabilities::codex_observed(),
        account: AccountObservation::Observed(AccountClass::ChatGpt),
        models: Some(vec![
            ModelCapability {
                id: ModelId::new("gpt-6.2-sol").unwrap(),
                supported_efforts: vec![
                    ReasoningEffort::Low,
                    ReasoningEffort::Medium,
                    ReasoningEffort::High,
                    ReasoningEffort::XHigh,
                ],
            },
            ModelCapability {
                id: ModelId::new("gpt-6-luna").unwrap(),
                supported_efforts: vec![ReasoningEffort::Low, ReasoningEffort::Medium],
            },
        ]),
        app_server_capability: CapabilityStatus::Supported,
        rate_limit_reset_at: None,
        limits: None,
    }
}

#[test]
fn a1_parses_example_workflow_and_hashes_raw_bytes() {
    let path = repo_workflow_path();
    let raw_bytes = std::fs::read(&path).expect("example WORKFLOW.md should exist");
    let expected_digest = WorkflowDigest::from_bytes(&raw_bytes);

    let workflow = Workflow::load(&path).expect("example WORKFLOW.md should parse cleanly");
    assert_eq!(workflow.digest, expected_digest);
    assert_eq!(workflow.digest.as_str().len(), 64);
    assert_eq!(
        workflow.config.workspace.base_ref,
        BaseRef::QualifiedRef("refs/heads/main".to_owned())
    );
    assert_eq!(
        workflow.config.codex().unwrap().model.as_str(),
        "gpt-6.2-sol"
    );
    assert_eq!(
        workflow.config.codex().unwrap().effort,
        Some(ReasoningEffort::High)
    );
    assert_eq!(
        workflow.config.codex().unwrap().profile.as_str(),
        "symphony-worktree"
    );
    assert_eq!(
        workflow.config.codex().unwrap().approval_policy,
        ApprovalPolicy::OnRequest
    );

    let mut mutated = raw_bytes;
    mutated.push(b'\n');
    let mutated_workflow = Workflow::parse_bytes(&mutated, None).expect("mutated still valid");
    assert_ne!(workflow.digest, mutated_workflow.digest);
}

#[test]
fn a1_rejects_malformed_and_duplicate_yaml() {
    let malformed = "---\ntracker:\n  kind: [unclosed\n---\n{{ issue.title }}";
    assert!(matches!(
        Workflow::parse_str(malformed),
        Err(WorkflowError::YamlParse(_))
    ));

    let duplicate_nested = valid_workflow_with(
        Some(
            r#"tracker:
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
"#,
        ),
        None,
    );
    assert!(matches!(
        Workflow::parse_str(&duplicate_nested),
        Err(WorkflowError::YamlParse(_))
    ));
}

#[test]
fn a1_rejects_unknown_fields_mode_selector_hooks_and_invalid_values() {
    // Mode selector must be rejected.
    let with_mode = valid_workflow_with(
        Some(
            r#"mode: autonomous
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
"#,
        ),
        None,
    );
    let err = Workflow::parse_str(&with_mode).unwrap_err();
    assert!(err.to_string().contains("mode"), "unexpected error: {err}");

    // Phase 2: valid hook configuration is accepted with defaults applied per field.
    let with_hooks = valid_workflow_with(
        Some(
            r#"hooks:
  after_create: "echo after-create"
  before_run: "echo before-run"
  after_run: "echo after-run"
  before_remove: "echo before-remove"
  timeout_ms: 15000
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
"#,
        ),
        None,
    );
    let parsed_hooks = Workflow::parse_str(&with_hooks).expect("valid hooks must be accepted");
    assert_eq!(
        parsed_hooks.config.hooks.after_create.as_deref(),
        Some("echo after-create")
    );
    assert_eq!(
        parsed_hooks.config.hooks.before_run.as_deref(),
        Some("echo before-run")
    );
    assert_eq!(
        parsed_hooks.config.hooks.after_run.as_deref(),
        Some("echo after-run")
    );
    assert_eq!(
        parsed_hooks.config.hooks.before_remove.as_deref(),
        Some("echo before-remove")
    );
    assert_eq!(parsed_hooks.config.hooks.timeout_ms, 15000);

    // Default hook timeout is 60_000ms when `hooks` is omitted.
    let without_hooks =
        Workflow::parse_str(&valid_workflow_with(None, None)).expect("default workflow parses");
    assert_eq!(without_hooks.config.hooks.timeout_ms, 60_000);
    assert!(!without_hooks.config.hooks.has_any_hook());

    // Unknown fields inside `hooks` must still be rejected.
    let unknown_hook_field = valid_workflow_with(
        Some(
            r#"hooks:
  bogus: "echo hi"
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
"#,
        ),
        None,
    );
    assert!(matches!(
        Workflow::parse_str(&unknown_hook_field),
        Err(WorkflowError::YamlParse(_))
    ));

    // Zero hook timeout must be rejected.
    let zero_hook_timeout = valid_workflow_with(
        Some(
            r#"hooks:
  timeout_ms: 0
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
"#,
        ),
        None,
    );
    assert!(matches!(
        Workflow::parse_str(&zero_hook_timeout),
        Err(WorkflowError::InvalidField { ref field, .. }) if field == "hooks.timeout_ms"
    ));

    // Empty or whitespace-only hook scripts must be rejected.
    for empty_script in ["\"\"", "\"   \""] {
        let empty_hook = valid_workflow_with(
            Some(&format!(
                r#"hooks:
  after_create: {empty_script}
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
"#
            )),
            None,
        );
        assert!(matches!(
            Workflow::parse_str(&empty_hook),
            Err(WorkflowError::InvalidField { ref field, .. }) if field == "hooks.after_create"
        ));
    }

    // NUL bytes inside a hook script must be rejected.
    let nul_hook = valid_workflow_with(
        Some(
            r#"hooks:
  after_create: "echo hi\0there"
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
"#,
        ),
        None,
    );
    assert!(matches!(
        Workflow::parse_str(&nul_hook),
        Err(WorkflowError::InvalidField { ref field, .. }) if field == "hooks.after_create"
    ));

    // Unknown top-level fields must still be rejected.
    let unknown_top_level = valid_workflow_with(
        Some(
            r#"bogus_top_level: true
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
"#,
        ),
        None,
    );
    assert!(matches!(
        Workflow::parse_str(&unknown_top_level),
        Err(WorkflowError::YamlParse(_))
    ));

    // Missing model must be rejected.
    let missing_model = valid_workflow_with(
        Some(
            r#"tracker:
  kind: local
workspace:
  root: /tmp/symphony-worktrees
  base_ref: refs/heads/main
codex:
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
"#,
        ),
        None,
    );
    assert!(matches!(
        Workflow::parse_str(&missing_model),
        Err(WorkflowError::InvalidField { ref field, .. }) if field == "codex.model"
    ));

    // Unsupported profile setting must be rejected.
    let wrong_profile = valid_workflow_with(
        Some(
            r#"tracker:
  kind: local
workspace:
  root: /tmp/symphony-worktrees
  base_ref: refs/heads/main
codex:
  model: gpt-6.2-sol
  effort: high
  profile: workspace-write
verification:
  commands:
    - - cargo
      - check
"#,
        ),
        None,
    );
    assert!(matches!(
        Workflow::parse_str(&wrong_profile),
        Err(WorkflowError::InvalidField { ref field, .. }) if field == "codex.profile"
    ));

    // Broader approval policy must be rejected.
    let wrong_approval = valid_workflow_with(
        Some(
            r#"tracker:
  kind: local
workspace:
  root: /tmp/symphony-worktrees
  base_ref: refs/heads/main
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
  approval_policy: never
verification:
  commands:
    - - cargo
      - check
"#,
        ),
        None,
    );
    assert!(matches!(
        Workflow::parse_str(&wrong_approval),
        Err(WorkflowError::InvalidField { ref field, .. }) if field == "codex.approval_policy"
    ));

    // Shell string form of codex.command must be rejected.
    let shell_command = valid_workflow_with(
        Some(
            r#"tracker:
  kind: local
workspace:
  root: /tmp/symphony-worktrees
  base_ref: refs/heads/main
codex:
  command: "codex app-server --listen stdio://"
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
"#,
        ),
        None,
    );
    assert!(matches!(
        Workflow::parse_str(&shell_command),
        Err(WorkflowError::YamlParse(_))
    ));

    // Dollar-variable reference in path must be rejected.
    let env_var_root = valid_workflow_with(
        Some(
            r#"tracker:
  kind: local
workspace:
  root: $HOME/symphony-worktrees
  base_ref: refs/heads/main
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
"#,
        ),
        None,
    );
    assert!(matches!(
        Workflow::parse_str(&env_var_root),
        Err(WorkflowError::InvalidField { ref field, .. }) if field == "workspace.root"
    ));

    // Empty verification commands must be rejected.
    let empty_verification = valid_workflow_with(
        Some(
            r#"tracker:
  kind: local
workspace:
  root: /tmp/symphony-worktrees
  base_ref: refs/heads/main
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands: []
"#,
        ),
        None,
    );
    assert!(matches!(
        Workflow::parse_str(&empty_verification),
        Err(WorkflowError::InvalidField { ref field, .. }) if field == "verification.commands"
    ));
}

#[test]
fn a1_base_ref_requires_fully_qualified_ref_or_full_commit_sha() {
    for ambiguous in [
        "main",
        "HEAD",
        "origin/main",
        "c63c7f3b6637",
        "refs/heads/main..other",
        "refs/heads/foo.lock",
        "refs/heads/",
        "C63C7F3B6637ABE68B1BABAA6BDFD9D06159A47A",
    ] {
        assert!(
            matches!(
                BaseRef::parse(ambiguous),
                Err(WorkflowError::AmbiguousBaseRef { .. })
            ),
            "expected `{ambiguous}` to be rejected as ambiguous"
        );
    }

    assert_eq!(
        BaseRef::parse("refs/heads/main").unwrap(),
        BaseRef::QualifiedRef("refs/heads/main".to_owned())
    );
    assert_eq!(
        BaseRef::parse("refs/remotes/origin/main").unwrap(),
        BaseRef::QualifiedRef("refs/remotes/origin/main".to_owned())
    );
    assert_eq!(
        BaseRef::parse("refs/tags/v0.1.0").unwrap(),
        BaseRef::QualifiedRef("refs/tags/v0.1.0".to_owned())
    );
    assert_eq!(
        BaseRef::parse("c63c7f3b6637abe68b1babaa6bdfd9d06159a47a").unwrap(),
        BaseRef::CommitSha("c63c7f3b6637abe68b1babaa6bdfd9d06159a47a".to_owned())
    );
}

#[test]
fn a1_rejects_unknown_liquid_filters_and_variables_even_in_unexecuted_branches() {
    // Unknown variable inside an unexecuted `{% if attempt %}` branch must fail at parse time.
    let unexecuted_unknown_field = valid_workflow_with(
        None,
        Some(
            r#"Task: {{ issue.title }}
{% if attempt %}
Retry detail: {{ issue.nonexistent_field }}
{% endif %}"#,
        ),
    );
    assert!(matches!(
        Workflow::parse_str(&unexecuted_unknown_field),
        Err(WorkflowError::Prompt(PromptError::UnknownVariable { ref name }))
            if name == "issue.nonexistent_field"
    ));

    // Unknown root variable inside `{% if false %}` must fail at parse time.
    let dead_branch_unknown_root = valid_workflow_with(
        None,
        Some(
            r#"Task: {{ issue.title }}
{% if false %}
{{ ghost_variable }}
{% endif %}"#,
        ),
    );
    assert!(matches!(
        Workflow::parse_str(&dead_branch_unknown_root),
        Err(WorkflowError::Prompt(PromptError::UnknownVariable { ref name }))
            if name == "ghost_variable"
    ));

    // Unknown nested field on loop local inside `for blocker in issue.blockers`.
    let unknown_blocker_field = valid_workflow_with(
        None,
        Some(
            r#"{% for blocker in issue.blockers %}
{{ blocker.unknown_attr }}
{% endfor %}"#,
        ),
    );
    assert!(matches!(
        Workflow::parse_str(&unknown_blocker_field),
        Err(WorkflowError::Prompt(PromptError::UnknownVariable { ref name }))
            if name == "blocker.unknown_attr"
    ));

    // Loop local referenced after `endfor` is out of scope.
    let leaked_loop_local = valid_workflow_with(
        None,
        Some(
            r#"{% for label in issue.labels %}{{ label }}{% endfor %}
{{ label }}"#,
        ),
    );
    assert!(matches!(
        Workflow::parse_str(&leaked_loop_local),
        Err(WorkflowError::Prompt(PromptError::UnknownVariable { ref name }))
            if name == "label"
    ));

    for invalid_variable in [
        "{% if issue.títle == 'x' %}ignored{% endif %}",
        "{% for label in issue.labels %}{{ label }}{% else %}{{ label }}{% endfor %}",
    ] {
        let source = valid_workflow_with(None, Some(invalid_variable));
        assert!(matches!(
            Workflow::parse_str(&source),
            Err(WorkflowError::Prompt(PromptError::UnknownVariable { .. }))
        ));
    }

    // Unknown Liquid filter rejected by the real liquid runtime.
    let unknown_filter = valid_workflow_with(None, Some("{{ issue.title | no_such_filter }}"));
    assert!(matches!(
        Workflow::parse_str(&unknown_filter),
        Err(WorkflowError::Prompt(PromptError::LiquidParse(_)))
    ));
}

#[test]
fn a2_renders_first_and_retry_attempts_with_nested_labels_and_blockers() {
    assert_eq!(Attempt::retry(0), None);

    let workflow = Workflow::load(repo_workflow_path()).expect("example workflow parses");
    let issue = Issue {
        id: "task-42".to_owned(),
        identifier: "SYM-42".to_owned(),
        title: "Harden preflight parser".to_owned(),
        description: Some("Exercise nested labels and blockers.".to_owned()),
        state: "Open".to_owned(),
        priority: Some(1),
        labels: vec!["security".to_owned(), "unit-a".to_owned()],
        blockers: vec![
            IssueBlocker {
                id: "task-10".to_owned(),
                identifier: "SYM-10".to_owned(),
                state: "Done".to_owned(),
                title: Some("Initialize workspace".to_owned()),
            },
            IssueBlocker {
                id: "task-11".to_owned(),
                identifier: "SYM-11".to_owned(),
                state: "Open".to_owned(),
                title: None,
            },
        ],
        created_at: Some("2026-12-03T01:00:00Z".to_owned()),
        updated_at: Some("2026-12-03T01:30:00Z".to_owned()),
    };

    let first = workflow
        .render_prompt(&issue, Attempt::First)
        .expect("first-attempt render should succeed");
    assert!(first.contains("SYM-42 (task-42)"));
    assert!(first.contains("- security"));
    assert!(first.contains("- unit-a"));
    assert!(first.contains("- SYM-10 (task-10): Done — Initialize workspace"));
    assert!(first.contains("- SYM-11 (task-11): Open"));
    assert!(first.contains("This is the initial attempt for this task."));
    assert!(!first.contains("This is retry attempt #"));

    let retry = workflow
        .render_prompt(&issue, Attempt::retry(3).unwrap())
        .expect("retry-attempt render should succeed");
    assert!(retry.contains("SYM-42 (task-42)"));
    assert!(retry.contains("- security"));
    assert!(retry.contains("- SYM-10 (task-10): Done — Initialize workspace"));
    assert!(retry.contains("This is retry attempt #3."));
    assert!(!retry.contains("This is the initial attempt for this task."));
}

#[test]
fn a4_discovery_policy_authorizes_pinned_profile_and_fails_closed() {
    let workflow = Workflow::load(repo_workflow_path()).expect("example workflow parses");
    let config = &workflow.config;

    // Baseline: ChatGPT account + visible model/effort + pinned symphony-worktree profile.
    let ok = authorize_discovery(config, &authorized_availability())
        .expect("authorized discovery should pass");
    assert_eq!(ok.account_class, AccountClass::ChatGpt);
    assert_eq!(ok.model.as_str(), "gpt-6.2-sol");
    assert_eq!(ok.effort, Some(ReasoningEffort::High));
    assert_eq!(ok.profile.as_str(), "symphony-worktree");
    assert_eq!(ok.approval_policy, ApprovalPolicy::OnRequest);

    // 1. API-key account must fail preflight.
    let mut api_key = authorized_availability();
    api_key.account = AccountObservation::Observed(AccountClass::ApiKey);
    assert!(matches!(
        authorize_discovery(config, &api_key),
        Err(AuthorizationError::UnauthorizedAccountClass {
            actual: AccountClass::ApiKey,
            ..
        })
    ));

    // 2. Unavailable account evidence fails closed.
    let mut missing_account = authorized_availability();
    missing_account.account = AccountObservation::Unavailable {
        reason: "account/read returned empty".to_owned(),
    };
    assert!(matches!(
        authorize_discovery(config, &missing_account),
        Err(AuthorizationError::AccountUnavailable { .. })
    ));

    // 3. Non-allowlisted / not-visible model must fail preflight.
    let mut missing_model = authorized_availability();
    missing_model.models = Some(vec![ModelCapability {
        id: ModelId::new("gpt-6-luna").unwrap(),
        supported_efforts: vec![ReasoningEffort::High],
    }]);
    assert!(matches!(
        authorize_discovery(config, &missing_model),
        Err(AuthorizationError::ModelNotVisible { .. })
    ));

    // 4. Unsupported reasoning effort must fail preflight.
    let mut unsupported_effort = authorized_availability();
    unsupported_effort.models = Some(vec![ModelCapability {
        id: ModelId::new("gpt-6.2-sol").unwrap(),
        supported_efforts: vec![ReasoningEffort::Low, ReasoningEffort::Medium],
    }]);
    assert!(matches!(
        authorize_discovery(config, &unsupported_effort),
        Err(AuthorizationError::UnsupportedReasoningEffort { .. })
    ));

    // 5. Missing model catalog fails closed.
    let mut no_catalog = authorized_availability();
    no_catalog.models = None;
    assert!(matches!(
        authorize_discovery(config, &no_catalog),
        Err(AuthorizationError::ModelCatalogUnavailable)
    ));
}

#[test]
fn phase4_route_errors_identify_the_invalid_field_and_authorization_is_opt_in() {
    let legacy = valid_workflow_with(None, None);
    let explicit = legacy.replace("codex:\n", "providers:\n  codex:\n").replace(
        "  model: gpt-6.2-sol\n  effort: high\n  profile: symphony-worktree\n  approval_policy: on-request",
        "    model: gpt-6.2-sol\n    effort: high\n    profile: symphony-worktree\n    approval_policy: on-request",
    );
    assert!(
        Workflow::parse_str(&legacy)
            .unwrap()
            .config
            .codex()
            .unwrap()
            .authorized
    );
    let explicit_workflow = Workflow::parse_str(&explicit).unwrap();
    assert!(!explicit_workflow.config.codex().unwrap().authorized);
    assert!(
        explicit_workflow
            .config
            .effective_default_provider()
            .is_none()
    );

    for (routing, field) in [
        ("  default_provider: absent", "routing.default_provider"),
        ("  categories:\n    docs: absent", "routing.categories.docs"),
        (
            "  categories:\n    BadName: codex",
            "routing.categories.BadName",
        ),
        ("  categories:\n    docs: codex\n    docs: codex", "docs"),
    ] {
        let invalid = legacy.replace("codex:\n", &format!("routing:\n{routing}\ncodex:\n"));
        let error = Workflow::parse_str(&invalid).expect_err("route should be rejected");
        assert!(error.to_string().contains(field), "{error}");
    }
}

#[test]
fn a2b_renders_dependency_handoffs_and_rejects_unknown_dependency_fields() {
    let body = r#"Issue {{ issue.identifier }}
{% if dependencies.size > 0 %}Deps:
{% for dependency in dependencies %}- {{ dependency.identifier }} ({{ dependency.id }}): {{ dependency.title }}
{% if dependency.handoff %}  Handoff: {{ dependency.handoff }}{% endif %}
{% endfor %}{% endif %}"#;
    let workflow = Workflow::parse_str(&valid_workflow_with(None, Some(body))).expect("parses");
    let issue = Issue {
        id: "task-2".to_owned(),
        identifier: "SYM-2".to_owned(),
        title: "Second step".to_owned(),
        description: None,
        state: "Open".to_owned(),
        priority: None,
        labels: Vec::new(),
        blockers: Vec::new(),
        created_at: None,
        updated_at: None,
    };
    let dependencies = vec![
        symphony_core::PromptDependency {
            id: "task-1".to_owned(),
            identifier: "SYM-1".to_owned(),
            title: "First step".to_owned(),
            handoff: Some("Added the parser.".to_owned()),
        },
        symphony_core::PromptDependency {
            id: "task-3".to_owned(),
            identifier: "SYM-3".to_owned(),
            title: "Other step".to_owned(),
            handoff: None,
        },
    ];
    let rendered = workflow
        .render_prompt_with_dependencies(&issue, Attempt::First, &dependencies)
        .expect("dependency render");
    assert!(rendered.contains("- SYM-1 (task-1): First step"));
    assert!(rendered.contains("Handoff: Added the parser."));
    assert!(rendered.contains("- SYM-3 (task-3): Other step"));
    assert!(!rendered.contains("Handoff: \n"));

    // Rendering without dependencies still works and skips the block.
    let empty = workflow
        .render_prompt_with_dependencies(&issue, Attempt::First, &[])
        .expect("empty dependency render");
    assert!(!empty.contains("Deps:"));

    let unknown = valid_workflow_with(
        None,
        Some(
            "{{ issue.title }}{% for dependency in dependencies %}{{ dependency.nope }}{% endfor %}",
        ),
    );
    assert!(matches!(
        Workflow::parse_str(&unknown),
        Err(WorkflowError::Prompt(PromptError::UnknownVariable { ref name }))
            if name == "dependency.nope"
    ));
}
