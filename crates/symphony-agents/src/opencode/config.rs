use std::path::Path;

use serde_json::{Value, json};

/// Native OpenCode v2 permissions. The isolated HOME and config directories are set separately.
pub(super) fn native_config(operator_home: Option<&Path>) -> Value {
    let mut permissions = vec![
        json!({"action": "*", "resource": "*", "effect": "allow"}),
        json!({"action": "external_directory", "resource": "*", "effect": "ask"}),
    ];
    for &prefix in crate::CONSEQUENTIAL_COMMANDS {
        for resource in [prefix.to_owned(), format!("{prefix} *")] {
            permissions.push(json!({"action": "shell", "resource": resource, "effect": "ask"}));
        }
    }
    let mut sensitive = vec![
        "**/.env*".to_owned(),
        "/Library/Keychains".to_owned(),
        "/Library/Keychains/*".to_owned(),
    ];
    if let Some(home) = operator_home {
        for path in [
            ".ssh",
            ".aws",
            ".gnupg",
            ".config/gh",
            ".codex",
            ".claude.json",
            ".netrc",
            "Library/Keychains",
            ".cargo/credentials",
            ".cargo/credentials.toml",
        ] {
            let path = home.join(path).display().to_string();
            sensitive.extend([path.clone(), format!("{path}/*")]);
        }
    }
    let mut policies = Vec::new();
    for path in sensitive {
        for action in ["read", "edit"] {
            permissions.push(json!({"action": action, "resource": path, "effect": "deny"}));
            policies.push(json!({"action": "tool.use", "resource": format!("{action}:{path}"), "effect": "deny"}));
        }
        if path.starts_with('/') {
            permissions
                .push(json!({"action": "external_directory", "resource": path, "effect": "deny"}));
        }
    }
    json!({
        "update": "disable", "share": "disabled", "automations": false,
        "plugins": [], "mcp": {"servers": {}},
        "permissions": permissions, "policies": policies,
    })
}

#[cfg(test)]
#[test]
fn native_config_allows_native_tools_and_asks_without_a_shell_wrapper() {
    let config = native_config(Some(Path::new("/fixture/home")));
    assert!(config.get("shell").is_none());
    let permissions = config["permissions"].as_array().unwrap();
    for (action, resource, effect) in [
        ("*", "*", "allow"),
        ("external_directory", "*", "ask"),
        ("shell", "rm *", "ask"),
        ("shell", "git push *", "ask"),
        ("shell", "gh pr merge *", "ask"),
        ("read", "/fixture/home/.ssh/*", "deny"),
        ("edit", "/fixture/home/.codex/*", "deny"),
        ("read", "**/.env*", "deny"),
    ] {
        assert!(
            permissions
                .contains(&json!({"action": action, "resource": resource, "effect": effect}))
        );
    }
}
