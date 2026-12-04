//! Per-worker macOS Seatbelt confinement and shell wrapper for OpenCode.

use std::{
    fmt::Write as _,
    fs, io,
    path::{Path, PathBuf},
};

use symphony_core::AgentError;

use crate::acp::wire::{denied, retry, unsupported};

pub const SANDBOX_EXEC_PATH: &str = "/usr/bin/sandbox-exec";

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
///
/// `toolchain_home` (the operator's canonical `HOME`) adds read-only Rust toolchain roots.
pub(super) fn prepare_worker_sandbox(
    private_root: &Path,
    worktree: &Path,
    read_only: bool,
    git_common_dir: Option<&Path>,
    toolchain_home: Option<&Path>,
) -> Result<WorkerSandbox, AgentError> {
    if !is_seatbelt_available() {
        return Err(unsupported(
            "OpenCode OS sandbox confinement requires macOS /usr/bin/sandbox-exec; Linux bwrap is not in scope",
        ));
    }
    let private_real = fs::canonicalize(private_root).map_err(sandbox_io)?;
    let worktree_real = fs::canonicalize(worktree).map_err(sandbox_io)?;
    let common_real = git_common_dir
        .map(fs::canonicalize)
        .transpose()
        .map_err(sandbox_io)?;
    let home_real = toolchain_home
        .map(fs::canonicalize)
        .transpose()
        .map_err(sandbox_io)?;
    let worker_tmp_dir = private_real.join("worker-tmp");
    fs::create_dir_all(&worker_tmp_dir).map_err(sandbox_io)?;
    let worker_tmp_real = fs::canonicalize(&worker_tmp_dir).map_err(sandbox_io)?;

    let wrapper_path = private_real.join("sandbox-shell.sh");
    let mut profile_text = render_seatbelt_profile(
        &worktree_real,
        &worker_tmp_real,
        read_only,
        home_real.as_deref(),
    )?;
    // Git stats each ancestor while resolving an absolute linked-worktree path.
    let ancestors: std::collections::BTreeSet<_> = worktree_real
        .ancestors()
        .chain(common_real.iter().flat_map(|common| common.ancestors()))
        .collect();
    for ancestor in ancestors {
        let path = sbpl_quote(ancestor)?;
        writeln!(
            profile_text,
            "(allow file-read-metadata (literal \"{path}\"))"
        )
        .unwrap();
    }
    let wrapper = sbpl_quote(&wrapper_path)?;
    writeln!(profile_text, "(allow file-read* (literal \"{wrapper}\"))").unwrap();
    if let Some(common) = &common_real {
        let common = sbpl_quote(common)?;
        writeln!(profile_text, "(allow file-read* (subpath \"{common}\"))").unwrap();
        writeln!(profile_text, "(deny file-write* (subpath \"{common}\"))").unwrap();
    }
    let profile_path = private_real.join("sandbox.sb");
    fs::write(&profile_path, profile_text).map_err(sandbox_io)?;

    let wrapper_text =
        render_wrapper_script(&profile_path, &worker_tmp_real, home_real.as_deref())?;
    fs::write(&wrapper_path, wrapper_text).map_err(sandbox_io)?;
    set_executable_0700(&wrapper_path)?;

    Ok(WorkerSandbox {
        profile_path: fs::canonicalize(&profile_path).map_err(sandbox_io)?,
        wrapper_path: fs::canonicalize(&wrapper_path).map_err(sandbox_io)?,
        worker_tmp_dir: worker_tmp_real,
    })
}

/// The operator's canonical `HOME`, used only to locate read-only Rust toolchain roots.
pub(super) fn toolchain_home() -> Option<PathBuf> {
    std::env::var_os("HOME").and_then(|home| fs::canonicalize(home).ok())
}

/// Renders the Seatbelt SBPL profile for one OpenCode worker.
pub(crate) fn render_seatbelt_profile(
    worktree_real: &Path,
    worker_tmp_real: &Path,
    read_only: bool,
    home_real: Option<&Path>,
) -> Result<String, AgentError> {
    let worktree = sbpl_quote(worktree_real)?;
    let tmp = sbpl_quote(worker_tmp_real)?;
    let mut profile = include_str!("seatbelt_base.sbpl").to_owned();
    writeln!(profile, "(allow file-read* (subpath \"{worktree}\"))").unwrap();
    writeln!(
        profile,
        "(allow file-read* file-write* (subpath \"{tmp}\"))"
    )
    .unwrap();
    if !read_only {
        writeln!(profile, "(allow file-write* (subpath \"{worktree}\"))").unwrap();
        writeln!(profile, "(deny file-write* (subpath \"{worktree}/.git\"))").unwrap();
    }
    if let Some(home_real) = home_real {
        let home = sbpl_quote(home_real)?;
        // Read-only toolchains; writes stay denied by `(deny default)`.
        for root in [".cargo/bin", ".cargo/registry", ".cargo/git", ".rustup"] {
            writeln!(profile, "(allow file-read* (subpath \"{home}/{root}\"))").unwrap();
        }
        let cargo_home = home_real.join(".cargo");
        for path in home_real.ancestors().chain([cargo_home.as_path()]) {
            let path = sbpl_quote(path)?;
            writeln!(profile, "(allow file-read-metadata (literal \"{path}\"))").unwrap();
        }
        // Last-match-wins keeps registry credentials unreadable even if a root above widens.
        for secret in [".cargo/credentials.toml", ".cargo/credentials"] {
            writeln!(profile, "(deny file-read* (literal \"{home}/{secret}\"))").unwrap();
        }
    }
    Ok(profile)
}

/// Builds the executable wrapper script configured as OpenCode's `config.shell`.
///
/// OpenCode's `Shell.create` invokes `<wrapper> -c <command>` for any non-fish/non-nu/
/// non-zsh/non-cmd/non-pwsh basename. Symphony's `sandbox_probe_command` invokes the
/// exact same wrapper with `-c 'exec "$@"' symphony-probe <canary argv>`.
pub(crate) fn render_wrapper_script(
    profile_path: &Path,
    worker_tmp_real: &Path,
    home_real: Option<&Path>,
) -> Result<String, AgentError> {
    let profile_sh = posix_single_quote(profile_path)?;
    let tmp_sh = posix_single_quote(worker_tmp_real)?;
    // OpenCode runs with an isolated HOME, so rustup proxies need the real toolchain roots.
    let toolchain = match home_real {
        Some(home) => format!(
            "export CARGO_HOME={} RUSTUP_HOME={}\n",
            posix_single_quote(&home.join(".cargo"))?,
            posix_single_quote(&home.join(".rustup"))?
        ),
        None => String::new(),
    };
    Ok(format!(
        "#!/bin/sh\n\
         export TMPDIR={tmp_sh}\n\
         {toolchain}\
         exec {SANDBOX_EXEC_PATH} -f {profile_sh} /bin/sh \"$@\"\n"
    ))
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

pub(super) fn sandbox_io(error: io::Error) -> AgentError {
    retry(format!("OpenCode sandbox setup failed: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn seatbelt_profile_denies_worktree_writes_in_read_only_mode() {
        let wt = Path::new("/tmp/symphony-worktree");
        let wtmp = Path::new("/tmp/symphony-worker-tmp");

        let rw = render_seatbelt_profile(wt, wtmp, false, None).expect("rw profile");
        assert!(rw.contains("(deny default)"));
        assert!(rw.contains("(allow file-write* (subpath \"/tmp/symphony-worktree\"))"));
        assert!(rw.contains("(deny file-write* (subpath \"/tmp/symphony-worktree/.git\"))"));

        let ro = render_seatbelt_profile(wt, wtmp, true, None).expect("ro profile");
        assert!(ro.contains("(deny default)"));
        assert!(ro.contains("(allow file-read* (subpath \"/tmp/symphony-worktree\"))"));
        assert!(!ro.contains("(allow file-write* (subpath \"/tmp/symphony-worktree\"))"));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn worker_shell_reads_worktree_but_denies_outside_reads() {
        let root = tempdir().unwrap();
        let worktree = tempdir().unwrap();
        let outside = root.path().join("read-canary");
        fs::write(&outside, "fixture").unwrap();
        fs::write(worktree.path().join("inside"), "fixture").unwrap();
        for read_only in [false, true] {
            let sandbox =
                prepare_worker_sandbox(root.path(), worktree.path(), read_only, None, None)
                    .unwrap();
            let output = std::process::Command::new(sandbox.wrapper_path)
                .current_dir(worktree.path())
                .args([
                    "-c",
                    r#"test "$(cat inside)" = fixture && ! cat "$1" >/dev/null"#,
                    "test",
                ])
                .arg(&outside)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "outside read was allowed or worktree read failed"
            );
            assert!(String::from_utf8_lossy(&output.stderr).contains("Operation not permitted"));
            assert!(
                fs::read_to_string(sandbox.profile_path)
                    .unwrap()
                    .contains("(deny default)")
            );
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn seatbelt_denies_launch_service_lookups() {
        let root = tempdir().unwrap();
        let worktree = tempdir().unwrap();
        let source = worktree.path().join("decisions.c");
        let binary = worktree.path().join("decisions");
        // Query the loaded policy. No service is contacted and no application is launched.
        fs::write(
            &source,
            r#"
#include <stdio.h>
#include <unistd.h>
extern int sandbox_check(pid_t, const char *, int, ...);
int main(void) {
    const char *services[] = {"com.apple.coreservices.launchservicesd", "com.apple.lsd.mapdb",
        "com.apple.lsd.open", "com.apple.system.opendirectoryd.libinfo"};
    for (int i = 0; i < 4; ++i)
        printf("%d\n", sandbox_check(getpid(), "mach-lookup", 2, services[i]));
    return 0;
}
"#,
        )
        .unwrap();
        assert!(
            std::process::Command::new("/usr/bin/cc")
                .arg(&source)
                .arg("-o")
                .arg(&binary)
                .status()
                .unwrap()
                .success()
        );
        let control = std::process::Command::new(&binary).output().unwrap();
        assert!(control.status.success());
        assert_eq!(control.stdout, b"0\n0\n0\n0\n");
        for read_only in [false, true] {
            let sandbox =
                prepare_worker_sandbox(root.path(), worktree.path(), read_only, None, None)
                    .unwrap();
            let observed = std::process::Command::new(sandbox.wrapper_path)
                .args(["-c", r#"exec "$1""#, "decisions"])
                .arg(&binary)
                .output()
                .unwrap();
            assert!(
                observed.status.success(),
                "{}",
                String::from_utf8_lossy(&observed.stderr)
            );
            assert_eq!(observed.stdout, b"1\n1\n1\n0\n");
        }
    }

    /// Runs `script` through the generated wrapper with an operator-like environment.
    #[cfg(target_os = "macos")]
    fn run_wrapped(sandbox: &WorkerSandbox, cwd: &Path, script: &str) -> std::process::Output {
        std::process::Command::new(&sandbox.wrapper_path)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .current_dir(cwd)
            .args(["-c", script])
            .output()
            .unwrap()
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn toolchain_roots_are_read_only_and_credentials_stay_unreadable() {
        let root = tempdir().unwrap();
        let worktree = tempdir().unwrap();
        // Symphony-created stand-ins; no real credential is read.
        let home = tempdir().unwrap();
        let h = home.path();
        for dir in [".cargo/registry/index", ".cargo/bin", ".rustup", ".ssh"] {
            fs::create_dir_all(h.join(dir)).unwrap();
        }
        fs::write(h.join(".cargo/registry/index/crate"), "fixture").unwrap();
        fs::write(h.join(".cargo/credentials.toml"), "stand-in").unwrap();
        fs::write(h.join(".cargo/credentials"), "stand-in").unwrap();
        fs::write(h.join(".ssh/id_ed25519"), "stand-in").unwrap();
        for read_only in [false, true] {
            let sandbox =
                prepare_worker_sandbox(root.path(), worktree.path(), read_only, None, Some(h))
                    .unwrap();
            let output = run_wrapped(
                &sandbox,
                worktree.path(),
                r#"test "$(cat "$CARGO_HOME/registry/index/crate")" = fixture \
                   && ! cat "$CARGO_HOME/credentials.toml" \
                   && ! cat "$CARGO_HOME/credentials" \
                   && ! cat "$CARGO_HOME/../.ssh/id_ed25519" \
                   && ! touch "$CARGO_HOME/registry/written" \
                   && ! touch "$RUSTUP_HOME/written""#,
            );
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(!h.join(".cargo/registry/written").exists());
            assert!(!h.join(".rustup/written").exists());
        }
    }

    /// Runs the host toolchain under the generated profile; reads no credential files.
    #[cfg(target_os = "macos")]
    #[test]
    fn host_rust_and_homebrew_tools_run_under_profile() {
        let Some(home) = toolchain_home() else { return };
        let root = tempdir().unwrap();
        let worktree = tempdir().unwrap();
        let sandbox =
            prepare_worker_sandbox(root.path(), worktree.path(), false, None, Some(&home)).unwrap();
        let mut tools = vec!["cargo", "rustc"];
        if std::process::Command::new("rg")
            .arg("--version")
            .output()
            .is_ok()
        {
            tools.push("rg");
        }
        for tool in tools {
            let output = run_wrapped(&sandbox, worktree.path(), &format!("{tool} --version"));
            assert!(
                output.status.success(),
                "{tool}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
}
