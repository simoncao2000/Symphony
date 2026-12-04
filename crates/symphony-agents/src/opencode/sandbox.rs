//! Per-worker macOS Seatbelt confinement, shell wrapper, `OPENCODE_CONFIG_CONTENT`
//! generation, and zero-turn effective-config verification for OpenCode.

use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

#[cfg(unix)]
use nix::{
    sys::signal::{Signal, killpg},
    unistd::Pid,
};
use serde_json::{Value, json};
use symphony_core::{AgentError, GroupProbe, probe_process_group};
use tokio::{io::AsyncReadExt, process::Command, time::timeout};

use crate::acp::wire::{denied, retry, unsupported};

pub const SANDBOX_EXEC_PATH: &str = "/usr/bin/sandbox-exec";
const MAX_CONFIG_PROBE_STDOUT: u64 = 256 * 1024;
const MAX_CONFIG_PROBE_STDERR: u64 = 8 * 1024;
const PROBE_TEARDOWN_TIMEOUT: Duration = Duration::from_secs(2);

/// Required in-process/external tool permissions that MUST evaluate to `deny`.
const REQUIRED_DENIED_PERMISSIONS: [&str; 12] = [
    "edit",
    "write",
    "patch",
    "webfetch",
    "websearch",
    "external_directory",
    "question",
    "doom_loop",
    "subagent",
    "skill",
    "machine_forward",
    "browser",
];

/// Required `tool.use` policy resources that MUST evaluate to `deny`.
const REQUIRED_DENIED_TOOL_POLICIES: [&str; 10] = [
    "edit:*",
    "write:*",
    "patch:*",
    "webfetch:*",
    "websearch:*",
    "external_directory:*",
    "question:*",
    "subagent:*",
    "machine_forward:*",
    "browser:*",
];

/// Required subsystem policy actions that MUST evaluate to `deny` on `*`.
const REQUIRED_DENIED_SUBSYSTEM_POLICIES: [&str; 4] =
    ["mcp.use", "plugin.use", "websearch.use", "skill.use"];

/// Paths materialized inside a per-worker private directory (outside the worktree)
/// so sandboxed shell commands cannot modify the Seatbelt profile or wrapper script.
#[derive(Debug, Clone)]
pub struct WorkerSandbox {
    pub profile_path: PathBuf,
    pub wrapper_path: PathBuf,
    pub worker_tmp_dir: PathBuf,
}

/// Returns `true` when macOS `sandbox-exec` is available on this host.
pub fn is_seatbelt_available() -> bool {
    #[cfg(target_os = "macos")]
    {
        Path::new(SANDBOX_EXEC_PATH).is_file()
    }
    #[cfg(not(target_os = "macos"))]
    {
        false
    }
}

/// Materializes the per-worker Seatbelt profile, per-worker `TMPDIR`, and executable
/// shell wrapper inside `private_root`.
///
/// The Seatbelt profile denies all network access and all filesystem writes except:
/// - `worktree` (omitted when `read_only` is `true`), excluding `<worktree>/.git`
/// - `worker_tmp_dir` (for compilers/build tools inside the sandbox)
/// - `/dev/null` and `/dev/tty`
pub fn prepare_worker_sandbox(
    private_root: &Path,
    worktree: &Path,
    read_only: bool,
) -> Result<WorkerSandbox, AgentError> {
    if !is_seatbelt_available() {
        return Err(unsupported(
            "OpenCode OS sandbox confinement requires macOS /usr/bin/sandbox-exec; Linux bwrap is not in scope",
        ));
    }
    let private_real = fs::canonicalize(private_root).map_err(sandbox_io)?;
    let worktree_real = fs::canonicalize(worktree).map_err(sandbox_io)?;
    let worker_tmp_dir = private_real.join("worker-tmp");
    fs::create_dir_all(&worker_tmp_dir).map_err(sandbox_io)?;
    let worker_tmp_real = fs::canonicalize(&worker_tmp_dir).map_err(sandbox_io)?;

    let profile_text = render_seatbelt_profile(&worktree_real, &worker_tmp_real, read_only)?;
    let profile_path = private_real.join("sandbox.sb");
    fs::write(&profile_path, profile_text).map_err(sandbox_io)?;

    let wrapper_text = render_wrapper_script(&profile_path, &worker_tmp_real)?;
    let wrapper_path = private_real.join("sandbox-shell.sh");
    fs::write(&wrapper_path, wrapper_text).map_err(sandbox_io)?;
    set_executable_0700(&wrapper_path)?;

    Ok(WorkerSandbox {
        profile_path: fs::canonicalize(&profile_path).map_err(sandbox_io)?,
        wrapper_path: fs::canonicalize(&wrapper_path).map_err(sandbox_io)?,
        worker_tmp_dir: worker_tmp_real,
    })
}

/// Renders the Seatbelt SBPL profile for one OpenCode worker.
pub fn render_seatbelt_profile(
    worktree_real: &Path,
    worker_tmp_real: &Path,
    read_only: bool,
) -> Result<String, AgentError> {
    let tmp_lit = sbpl_quote(worker_tmp_real)?;
    if read_only {
        return Ok(format!(
            "(version 1)\n\
             (allow default)\n\
             (deny network*)\n\
             (deny file-write*)\n\
             (allow file-write*\n\
               (subpath \"{tmp_lit}\")\n\
               (literal \"/dev/null\")\n\
               (literal \"/dev/tty\")\n\
             )\n"
        ));
    }
    let wt_lit = sbpl_quote(worktree_real)?;
    let git_meta = worktree_real.join(".git");
    let git_lit = sbpl_quote(&git_meta)?;
    // SBPL evaluates later rules with higher precedence: allow worktree writes,
    // then explicitly re-deny `<worktree>/.git` so linked Git metadata stays read-only.
    Ok(format!(
        "(version 1)\n\
         (allow default)\n\
         (deny network*)\n\
         (deny file-write*)\n\
         (allow file-write*\n\
           (subpath \"{wt_lit}\")\n\
           (subpath \"{tmp_lit}\")\n\
           (literal \"/dev/null\")\n\
           (literal \"/dev/tty\")\n\
         )\n\
         (deny file-write*\n\
           (literal \"{git_lit}\")\n\
           (subpath \"{git_lit}\")\n\
         )\n"
    ))
}

/// Builds the executable wrapper script configured as OpenCode's `config.shell`.
///
/// OpenCode's `Shell.create` invokes `<wrapper> -c <command>` for any non-fish/non-nu/
/// non-zsh/non-cmd/non-pwsh basename. Symphony's `sandbox_probe_command` invokes the
/// exact same wrapper with `-c 'exec "$@"' symphony-probe <canary argv>`.
pub fn render_wrapper_script(
    profile_path: &Path,
    worker_tmp_real: &Path,
) -> Result<String, AgentError> {
    let profile_sh = posix_single_quote(profile_path)?;
    let tmp_sh = posix_single_quote(worker_tmp_real)?;
    Ok(format!(
        "#!/bin/sh\n\
         export TMPDIR={tmp_sh}\n\
         exec {SANDBOX_EXEC_PATH} -f {profile_sh} /bin/sh \"$@\"\n"
    ))
}

/// Builds the Symphony-generated `OPENCODE_CONFIG_CONTENT` JSON object.
///
/// Sets `shell` to the Seatbelt wrapper and disables every in-process/external tool
/// that could bypass `config.shell` (edit/write/patch, webfetch, websearch, mcp,
/// plugins, lsp, formatter, external_directory, automations, share, update, subagent,
/// skill, question, machine_forward, browser, artifact, media generation).
pub fn build_confinement_config(wrapper_path: &Path) -> Result<Value, AgentError> {
    let shell_str = wrapper_path
        .to_str()
        .ok_or_else(|| denied("OpenCode sandbox wrapper path is not valid UTF-8"))?;
    Ok(json!({
        "shell": shell_str,
        "update": "disable",
        "share": "disabled",
        "automations": false,
        "websearch": false,
        "formatter": false,
        "lsp": false,
        "plugins": [],
        "mcp": { "servers": {} },
        "permissions": [
            { "action": "*", "resource": "*", "effect": "deny" },
            { "action": "read", "resource": "*", "effect": "allow" },
            { "action": "read", "resource": "*.env", "effect": "deny" },
            { "action": "read", "resource": "*.env.*", "effect": "deny" },
            { "action": "glob", "resource": "*", "effect": "allow" },
            { "action": "grep", "resource": "*", "effect": "allow" },
            { "action": "shell", "resource": "*", "effect": "allow" },
            { "action": "edit", "resource": "*", "effect": "deny" },
            { "action": "write", "resource": "*", "effect": "deny" },
            { "action": "patch", "resource": "*", "effect": "deny" },
            { "action": "webfetch", "resource": "*", "effect": "deny" },
            { "action": "websearch", "resource": "*", "effect": "deny" },
            { "action": "external_directory", "resource": "*", "effect": "deny" },
            { "action": "question", "resource": "*", "effect": "deny" },
            { "action": "doom_loop", "resource": "*", "effect": "deny" },
            { "action": "subagent", "resource": "*", "effect": "deny" },
            { "action": "skill", "resource": "*", "effect": "deny" },
            { "action": "machine_forward", "resource": "*", "effect": "deny" },
            { "action": "browser", "resource": "*", "effect": "deny" },
            { "action": "artifact", "resource": "*", "effect": "deny" },
            { "action": "automation", "resource": "*", "effect": "deny" },
            { "action": "image-generate", "resource": "*", "effect": "deny" },
            { "action": "video-generate", "resource": "*", "effect": "deny" }
        ],
        "policies": [
            { "action": "mcp.use", "resource": "*", "effect": "deny" },
            { "action": "plugin.use", "resource": "*", "effect": "deny" },
            { "action": "websearch.use", "resource": "*", "effect": "deny" },
            { "action": "skill.use", "resource": "*", "effect": "deny" },
            { "action": "tool.use", "resource": "edit:*", "effect": "deny" },
            { "action": "tool.use", "resource": "write:*", "effect": "deny" },
            { "action": "tool.use", "resource": "patch:*", "effect": "deny" },
            { "action": "tool.use", "resource": "webfetch:*", "effect": "deny" },
            { "action": "tool.use", "resource": "websearch:*", "effect": "deny" },
            { "action": "tool.use", "resource": "external_directory:*", "effect": "deny" },
            { "action": "tool.use", "resource": "question:*", "effect": "deny" },
            { "action": "tool.use", "resource": "subagent:*", "effect": "deny" },
            { "action": "tool.use", "resource": "machine_forward:*", "effect": "deny" },
            { "action": "tool.use", "resource": "browser:*", "effect": "deny" },
            { "action": "tool.use", "resource": "artifact:*", "effect": "deny" },
            { "action": "tool.use", "resource": "automation:*", "effect": "deny" },
            { "action": "tool.use", "resource": "image-generate:*", "effect": "deny" },
            { "action": "tool.use", "resource": "video-generate:*", "effect": "deny" }
        ]
    }))
}

/// Runs `opencode debug config --standalone` in an owned process group under `deadline`
/// and verifies that OpenCode actually loaded the wrapper shell and all denied tools.
#[cfg(unix)]
pub async fn run_effective_config_probe(
    mut command: Command,
    expected_wrapper: &Path,
    expected_config_dir: &Path,
    deadline: Duration,
) -> Result<(), AgentError> {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| unsupported(format!("could not launch OpenCode config probe: {error}")))?;
    let pgid = child.id().expect("newly spawned config probe has a pid");
    let mut guard = ProbeGroupGuard {
        pgid,
        confirmed_gone: false,
    };

    let mut stdout_pipe = child
        .stdout
        .take()
        .expect("piped stdout")
        .take(MAX_CONFIG_PROBE_STDOUT);
    let mut stderr_pipe = child
        .stderr
        .take()
        .expect("piped stderr")
        .take(MAX_CONFIG_PROBE_STDERR);
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();

    let outcome = timeout(deadline, async {
        tokio::try_join!(
            child.wait(),
            stdout_pipe.read_to_end(&mut stdout),
            stderr_pipe.read_to_end(&mut stderr)
        )
    })
    .await;

    let exited_cleanly = probe_process_group(pgid) == GroupProbe::Gone;
    if !exited_cleanly || outcome.is_err() {
        guard.kill();
    }
    let reaped = timeout(PROBE_TEARDOWN_TIMEOUT, async {
        let _ = child.wait().await;
        while probe_process_group(pgid) != GroupProbe::Gone {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if reaped.is_err() {
        return Err(AgentError::TeardownUnconfirmed {
            message: "OpenCode effective-config probe process group did not exit before teardown deadline"
                .to_owned(),
        });
    }
    guard.confirmed_gone = true;

    let status = match outcome {
        Ok(Ok((status, _, _))) => status,
        Ok(Err(error)) => {
            return Err(retry(format!(
                "OpenCode effective-config probe I/O failed: {error}"
            )));
        }
        Err(_) => {
            return Err(retry("OpenCode effective-config probe timed out"));
        }
    };

    if !status.success() {
        let stderr_text: String = String::from_utf8_lossy(&stderr)
            .trim()
            .chars()
            .take(256)
            .collect();
        return Err(denied(format!(
            "OpenCode effective-config probe failed (status {status}): {stderr_text}"
        )));
    }

    let entries: Vec<Value> = serde_json::from_slice(&stdout).map_err(|error| {
        denied(format!(
            "OpenCode effective-config probe did not return a JSON config list: {error}"
        ))
    })?;
    verify_effective_config_entries(&entries, expected_wrapper, expected_config_dir)
}

#[cfg(not(unix))]
pub async fn run_effective_config_probe(
    _command: Command,
    _expected_wrapper: &Path,
    _expected_config_dir: &Path,
    _deadline: Duration,
) -> Result<(), AgentError> {
    Err(unsupported(
        "OpenCode effective-config probe requires Unix process-group supervision",
    ))
}

/// Strictly validates the JSON config source list returned by `opencode debug config --standalone`.
///
/// Fails closed with `AgentError::PermissionDenied` if any external/user/project config
/// directory is present, if `shell` does not match `expected_wrapper`, or if any required
/// tool/subsystem disablement is missing or overridden.
pub fn verify_effective_config_entries(
    entries: &[Value],
    expected_wrapper: &Path,
    expected_config_dir: &Path,
) -> Result<(), AgentError> {
    if entries.is_empty() {
        return Err(denied(
            "OpenCode effective config is empty; could not observe loaded confinement settings",
        ));
    }

    let expected_wrapper_str = expected_wrapper
        .to_str()
        .ok_or_else(|| denied("expected sandbox wrapper path is not valid UTF-8"))?;
    let expected_cfg_real =
        fs::canonicalize(expected_config_dir).unwrap_or_else(|_| expected_config_dir.to_path_buf());

    let mut effective_shell: Option<String> = None;
    let mut effective_update: Option<String> = None;
    let mut effective_share: Option<String> = None;
    let mut effective_automations: Option<bool> = None;
    let mut effective_websearch: Option<Value> = None;
    let mut effective_formatter: Option<Value> = None;
    let mut effective_lsp: Option<Value> = None;
    let mut effective_plugins: Option<Vec<Value>> = None;
    let mut effective_mcp_servers: BTreeMap<String, Value> = BTreeMap::new();
    let mut permissions: Vec<(String, String, String)> = Vec::new();
    let mut policies: Vec<(String, String, String)> = Vec::new();
    let mut saw_document = false;

    for entry in entries {
        let Some(entry_type) = entry.get("type").and_then(Value::as_str) else {
            return Err(denied(
                "OpenCode effective config entry missing string `type`",
            ));
        };
        match entry_type {
            "directory" => {
                let Some(path_str) = entry.get("path").and_then(Value::as_str) else {
                    return Err(denied(
                        "OpenCode effective config directory entry missing `path`",
                    ));
                };
                // A missing directory is resolved through its parent so `/var` and `/private/var` agree.
                let raw = Path::new(path_str);
                let candidate = fs::canonicalize(raw)
                    .or_else(|error| match (raw.parent(), raw.file_name()) {
                        (Some(parent), Some(name)) => {
                            fs::canonicalize(parent).map(|parent| parent.join(name))
                        }
                        _ => Err(error),
                    })
                    .unwrap_or_else(|_| PathBuf::from(path_str));
                if !candidate.starts_with(&expected_cfg_real) {
                    return Err(denied(format!(
                        "OpenCode loaded config directory `{path_str}` outside isolated XDG_CONFIG_HOME"
                    )));
                }
            }
            "document" => {
                saw_document = true;
                let Some(info) = entry.get("info").and_then(Value::as_object) else {
                    return Err(denied(
                        "OpenCode effective config document missing `info` object",
                    ));
                };
                if let Some(shell) = info.get("shell").and_then(Value::as_str) {
                    effective_shell = Some(shell.to_owned());
                }
                if let Some(update) = info.get("update").and_then(Value::as_str) {
                    effective_update = Some(update.to_owned());
                }
                if let Some(share) = info.get("share").and_then(Value::as_str) {
                    effective_share = Some(share.to_owned());
                }
                if let Some(automations) = info.get("automations").and_then(Value::as_bool) {
                    effective_automations = Some(automations);
                }
                if let Some(websearch) = info.get("websearch") {
                    effective_websearch = Some(websearch.clone());
                }
                if let Some(formatter) = info.get("formatter") {
                    effective_formatter = Some(formatter.clone());
                }
                if let Some(lsp) = info.get("lsp") {
                    effective_lsp = Some(lsp.clone());
                }
                if let Some(plugins) = info.get("plugins").and_then(Value::as_array) {
                    effective_plugins = Some(plugins.clone());
                }
                if let Some(mcp) = info.get("mcp").and_then(Value::as_object)
                    && let Some(servers) = mcp.get("servers").and_then(Value::as_object)
                {
                    for (name, spec) in servers {
                        effective_mcp_servers.insert(name.clone(), spec.clone());
                    }
                }
                if let Some(rules) = info.get("permissions").and_then(Value::as_array) {
                    for rule in rules {
                        if let (Some(action), Some(resource), Some(effect)) = (
                            rule.get("action").and_then(Value::as_str),
                            rule.get("resource").and_then(Value::as_str),
                            rule.get("effect").and_then(Value::as_str),
                        ) {
                            permissions.push((
                                action.to_owned(),
                                resource.to_owned(),
                                effect.to_owned(),
                            ));
                        }
                    }
                }
                if let Some(rules) = info.get("policies").and_then(Value::as_array) {
                    for rule in rules {
                        if let (Some(action), Some(resource), Some(effect)) = (
                            rule.get("action").and_then(Value::as_str),
                            rule.get("resource").and_then(Value::as_str),
                            rule.get("effect").and_then(Value::as_str),
                        ) {
                            policies.push((
                                action.to_owned(),
                                resource.to_owned(),
                                effect.to_owned(),
                            ));
                        }
                    }
                }
            }
            other => {
                return Err(denied(format!(
                    "OpenCode effective config contained unrecognized entry type `{other}`"
                )));
            }
        }
    }

    if !saw_document {
        return Err(denied(
            "OpenCode effective config did not include Symphony's OPENCODE_CONFIG_CONTENT document",
        ));
    }

    if effective_shell.as_deref() != Some(expected_wrapper_str) {
        return Err(denied(format!(
            "OpenCode effective config `shell` was `{}` instead of Symphony's sandbox wrapper",
            effective_shell.as_deref().unwrap_or("<unset>")
        )));
    }
    if effective_update.as_deref() != Some("disable") {
        return Err(denied(
            "OpenCode effective config did not confirm `update: \"disable\"`",
        ));
    }
    if effective_share.as_deref() != Some("disabled") {
        return Err(denied(
            "OpenCode effective config did not confirm `share: \"disabled\"`",
        ));
    }
    if effective_automations != Some(false) {
        return Err(denied(
            "OpenCode effective config did not confirm `automations: false`",
        ));
    }
    if effective_websearch != Some(Value::Bool(false)) {
        return Err(denied(
            "OpenCode effective config did not confirm `websearch: false`",
        ));
    }
    if effective_formatter != Some(Value::Bool(false)) {
        return Err(denied(
            "OpenCode effective config did not confirm `formatter: false`",
        ));
    }
    if effective_lsp != Some(Value::Bool(false)) {
        return Err(denied(
            "OpenCode effective config did not confirm `lsp: false`",
        ));
    }
    if !matches!(effective_plugins.as_deref(), Some([])) {
        return Err(denied(
            "OpenCode effective config did not confirm `plugins: []`",
        ));
    }
    if !effective_mcp_servers.is_empty() {
        return Err(denied(
            "OpenCode effective config contains active MCP servers",
        ));
    }

    // OpenCode evaluates permission and policy rules last-match-wins (`findLast`).
    // Require both an explicit deny rule for each dangerous tool/subsystem and that
    // no later rule (explicit or wildcard) overrides it.
    for action in REQUIRED_DENIED_PERMISSIONS {
        if last_exact_effect(&permissions, action, "*").as_deref() != Some("deny")
            || last_matching_effect(&permissions, action, "*").as_deref() != Some("deny")
        {
            return Err(denied(format!(
                "OpenCode effective config did not confirm permission deny for `{action}`"
            )));
        }
    }
    for action in REQUIRED_DENIED_SUBSYSTEM_POLICIES {
        if last_exact_effect(&policies, action, "*").as_deref() != Some("deny")
            || last_matching_effect(&policies, action, "*").as_deref() != Some("deny")
        {
            return Err(denied(format!(
                "OpenCode effective config did not confirm policy deny for `{action}`"
            )));
        }
    }
    for resource in REQUIRED_DENIED_TOOL_POLICIES {
        if last_exact_effect(&policies, "tool.use", resource).as_deref() != Some("deny")
            || last_matching_effect(&policies, "tool.use", resource).as_deref() != Some("deny")
        {
            return Err(denied(format!(
                "OpenCode effective config did not confirm policy `tool.use` deny for `{resource}`"
            )));
        }
    }

    Ok(())
}

fn last_exact_effect(
    rules: &[(String, String, String)],
    action: &str,
    resource: &str,
) -> Option<String> {
    rules
        .iter()
        .rev()
        .find(|(a, r, _)| a == action && r == resource)
        .map(|(_, _, effect)| effect.clone())
}

fn last_matching_effect(
    rules: &[(String, String, String)],
    action: &str,
    resource: &str,
) -> Option<String> {
    rules
        .iter()
        .rev()
        .find(|(a, r, _)| (a == action || a == "*") && (r == resource || r == "*"))
        .map(|(_, _, effect)| effect.clone())
}

fn sbpl_quote(path: &Path) -> Result<String, AgentError> {
    let raw = path
        .to_str()
        .ok_or_else(|| denied("sandbox path is not valid UTF-8"))?;
    if raw.bytes().any(|b| matches!(b, 0 | b'\n' | b'\r')) {
        return Err(denied("sandbox path contains forbidden control characters"));
    }
    Ok(raw.replace('\\', "\\\\").replace('"', "\\\""))
}

fn posix_single_quote(path: &Path) -> Result<String, AgentError> {
    let raw = path
        .to_str()
        .ok_or_else(|| denied("wrapper path is not valid UTF-8"))?;
    if raw.bytes().any(|b| matches!(b, 0 | b'\n' | b'\r')) {
        return Err(denied("wrapper path contains forbidden control characters"));
    }
    let escaped = raw.replace('\'', "'\\''");
    Ok(format!("'{escaped}'"))
}

fn set_executable_0700(path: &Path) -> Result<(), AgentError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(sandbox_io)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Err(unsupported("POSIX executable permissions require Unix"))
    }
}

fn sandbox_io(error: io::Error) -> AgentError {
    retry(format!("OpenCode sandbox setup failed: {error}"))
}

#[cfg(unix)]
struct ProbeGroupGuard {
    pgid: u32,
    confirmed_gone: bool,
}

#[cfg(unix)]
impl ProbeGroupGuard {
    fn kill(&self) {
        if let Ok(pgid) = i32::try_from(self.pgid)
            && pgid > 0
        {
            let _ = killpg(Pid::from_raw(pgid), Signal::SIGKILL);
        }
    }
}

#[cfg(unix)]
impl Drop for ProbeGroupGuard {
    fn drop(&mut self) {
        if !self.confirmed_gone && probe_process_group(self.pgid) != GroupProbe::Gone {
            self.kill();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn seatbelt_profile_denies_worktree_writes_in_read_only_mode() {
        let wt = Path::new("/tmp/symphony-worktree");
        let wtmp = Path::new("/tmp/symphony-worker-tmp");

        let rw = render_seatbelt_profile(wt, wtmp, false).expect("rw profile");
        assert!(rw.contains("(deny network*)"));
        assert!(rw.contains("(deny file-write*)"));
        assert!(rw.contains("(subpath \"/tmp/symphony-worktree\")"));
        assert!(rw.contains("(subpath \"/tmp/symphony-worker-tmp\")"));
        assert!(rw.contains("(literal \"/tmp/symphony-worktree/.git\")"));

        let ro = render_seatbelt_profile(wt, wtmp, true).expect("ro profile");
        assert!(ro.contains("(deny network*)"));
        assert!(ro.contains("(deny file-write*)"));
        assert!(!ro.contains("/tmp/symphony-worktree"));
        assert!(ro.contains("(subpath \"/tmp/symphony-worker-tmp\")"));
    }

    #[test]
    fn effective_config_verifier_accepts_generated_config_and_rejects_tampering() {
        let root = tempdir().expect("tempdir");
        let cfg_dir = root.path().join("config");
        fs::create_dir(&cfg_dir).expect("mkdir config");
        let wrapper = root.path().join("sandbox-shell.sh");
        let info = build_confinement_config(&wrapper).expect("config");

        let valid = vec![
            json!({"type": "directory", "path": cfg_dir.join("opencode")}),
            json!({"type": "document", "info": info.clone()}),
        ];
        verify_effective_config_entries(&valid, &wrapper, &cfg_dir)
            .expect("valid generated config must pass");

        // Tamper 1: wrong shell
        let mut wrong_shell = info.clone();
        wrong_shell["shell"] = json!("/bin/sh");
        let err = verify_effective_config_entries(
            &[json!({"type": "document", "info": wrong_shell})],
            &wrapper,
            &cfg_dir,
        )
        .expect_err("wrong shell must be rejected");
        assert!(matches!(err, AgentError::PermissionDenied { .. }));

        // Tamper 2: leaked external config directory
        let leaked_dir = vec![
            json!({"type": "directory", "path": "/Users/someone/.config/opencode"}),
            json!({"type": "document", "info": info.clone()}),
        ];
        let err = verify_effective_config_entries(&leaked_dir, &wrapper, &cfg_dir)
            .expect_err("leaked external config dir must be rejected");
        assert!(matches!(err, AgentError::PermissionDenied { .. }));

        // Tamper 3: later permission rule re-enables `edit`
        let mut allow_edit = info.clone();
        allow_edit["permissions"]
            .as_array_mut()
            .unwrap()
            .push(json!({"action": "edit", "resource": "*", "effect": "allow"}));
        let err = verify_effective_config_entries(
            &[json!({"type": "document", "info": allow_edit})],
            &wrapper,
            &cfg_dir,
        )
        .expect_err("allowing in-process edit must be rejected");
        assert!(matches!(err, AgentError::PermissionDenied { .. }));

        // Tamper 4: websearch enabled
        let mut websearch_on = info;
        websearch_on["websearch"] = json!({"provider": "exa"});
        let err = verify_effective_config_entries(
            &[json!({"type": "document", "info": websearch_on})],
            &wrapper,
            &cfg_dir,
        )
        .expect_err("enabled websearch must be rejected");
        assert!(matches!(err, AgentError::PermissionDenied { .. }));
    }
}
