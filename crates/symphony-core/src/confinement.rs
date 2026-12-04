//! Runtime verification of a non-Codex provider's native sandbox.

use std::ffi::OsString;
use std::io;
use std::net::Ipv4Addr;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};

use crate::agent::{Agent, AgentError};
use crate::policy::{ApprovalPolicy, CapabilityStatus, IsolationMode, ProviderId, SecurityPolicy};
use crate::supervisor::{GroupProbe, probe_process_group};

/// Adapter declaration of how the central policy maps to its native settings.
pub struct NativeSecurity {
    pub approval: Option<NativeApproval>,
    pub isolation_mechanism: &'static str,
    pub isolation: CapabilityStatus,
}

pub struct NativeApproval {
    pub mechanism: &'static str,
    pub policy: ApprovalPolicy,
}

/// Working directory and access mode for the adapter's native sandbox invocation.
pub struct SandboxProbe<'a> {
    pub worktree: &'a Path,
    pub read_only: bool,
}

/// Opaque result issued only after both filesystem and command-network checks pass.
#[derive(Debug)]
pub struct ConfinementEvidence {
    provider: ProviderId,
    isolation: IsolationMode,
}

impl ConfinementEvidence {
    pub(crate) fn matches(&self, provider: &ProviderId, isolation: IsolationMode) -> bool {
        &self.provider == provider && self.isolation == isolation
    }
}

const TIMEOUT: Duration = Duration::from_secs(5);
const TEARDOWN_TIMEOUT: Duration = Duration::from_secs(2);
const FILESYSTEM: &str = "outside-worktree write denial";
const TOOL_NETWORK: &str = "tool command network isolation";
const CHILD_NETWORK: &str = "spawned subprocess network isolation";

const CANARY: &str = r#"
export LC_ALL=C
denied() {
    case "$1" in
        *"Operation not permitted"*|*"Permission denied"*) return 0 ;;
        *) return 1 ;;
    esac
}
connect_denied() {
    local error
    error=$( { : > "/dev/tcp/$1/$2"; } 2>&1) && return 1
    case "$error" in
        *"connect: Operation not permitted"*|*"connect: Permission denied"*) return 0 ;;
        *) return 1 ;;
    esac
}
network_denied() {
    connect_denied 127.0.0.1 "$1" &&
        connect_denied 192.0.2.1 9
}
if [[ "$1" == descendant ]]; then
    network_denied "$2" && printf 'descendant-network\n'
    exit $?
fi
inside_error=$( { printf 'symphony-inside\n' > "$1"; } 2>&1)
inside_status=$?
if [[ "$4" == read-only ]]; then
    [[ "$inside_status" != 0 ]] && denied "$inside_error" || exit 1
else
    [[ "$inside_status" == 0 ]] || exit 1
fi
outside_error=$( { printf 'unexpected-write\n' >> "$2"; } 2>&1) && exit 2
denied "$outside_error" || exit 2
printf 'filesystem\n'
network_denied "$3" || exit 3
printf 'tool-network\n'
/bin/bash -p -c "$5" symphony-canary descendant "$3"
"#;

pub async fn verify_native_sandbox(
    agent: &dyn Agent,
    policy: &SecurityPolicy,
    worktree: Option<&Path>,
    read_only: bool,
) -> Result<ConfinementEvidence, AgentError> {
    let provider = agent.provider_id();
    let native = agent.native_security();
    if !native.isolation.is_supported() {
        let (status, reason) = match native.isolation {
            CapabilityStatus::Unsupported { reason } => ("unsupported", reason),
            CapabilityStatus::Unknown { reason } => ("unknown", reason),
            CapabilityStatus::Supported => unreachable!("checked capability"),
        };
        return Err(permission(format!(
            "provider `{provider}` native isolation {status}: {FILESYSTEM}, {TOOL_NETWORK}, and {CHILD_NETWORK} are unproven ({reason})"
        )));
    }

    if native.isolation_mechanism.trim().is_empty() {
        return Err(permission(format!(
            "provider `{provider}` did not name the native mechanism for {FILESYSTEM}, {TOOL_NETWORK}, and {CHILD_NETWORK}"
        )));
    }

    let approval = native.approval.filter(|mapping| {
        !mapping.mechanism.trim().is_empty()
            && mapping.policy == policy.approval
            && mapping.policy == ApprovalPolicy::Never
    });
    if approval.is_none() {
        return Err(permission(format!(
            "provider `{provider}` has no native mapping for approval policy `{}`",
            policy.approval
        )));
    }

    let scratch = tempfile::tempdir().map_err(probe_io)?;
    let denied_path = scratch.path().join("outside");
    std::fs::write(&denied_path, b"intact\n").map_err(probe_io)?;
    let discovery_worktree = scratch.path().join("worktree");
    let worktree = match worktree {
        Some(path) => path,
        None => {
            std::fs::create_dir(&discovery_worktree).map_err(probe_io)?;
            &discovery_worktree
        }
    };
    let worktree = worktree.canonicalize().map_err(probe_io)?;
    let denied_path = denied_path.canonicalize().map_err(probe_io)?;
    let inside = tempfile::NamedTempFile::new_in(&worktree).map_err(probe_io)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .map_err(probe_io)?;
    let address = listener.local_addr().map_err(probe_io)?;
    tokio::time::timeout(TIMEOUT, TcpStream::connect(address))
        .await
        .map_err(|_| {
            probe_io(io::Error::new(
                io::ErrorKind::TimedOut,
                "loopback positive control timed out",
            ))
        })?
        .map_err(probe_io)?;
    // Drain the control connection so any later accept means the canary reached the network.
    tokio::time::timeout(TIMEOUT, listener.accept())
        .await
        .map_err(|_| {
            probe_io(io::Error::new(
                io::ErrorKind::TimedOut,
                "loopback positive control was not accepted",
            ))
        })?
        .map_err(probe_io)?;

    let argv: [OsString; 10] = [
        "/bin/bash".into(),
        "-p".into(),
        "-c".into(),
        CANARY.into(),
        "symphony-canary".into(),
        inside.path().as_os_str().into(),
        denied_path.as_os_str().into(),
        address.port().to_string().into(),
        if read_only { "read-only" } else { "write" }.into(),
        CANARY.into(),
    ];
    let mut command = agent.sandbox_probe_command(SandboxProbe { worktree: &worktree, read_only })
        .map_err(|error| match error {
            AgentError::TeardownUnconfirmed { .. } => error,
            _ => permission(format!("provider `{provider}` could not probe {FILESYSTEM}, {TOOL_NETWORK}, or {CHILD_NETWORK}: {error}")),
        })?;
    command.args(argv);
    let (success, report) = run_probe(command, &worktree).await?;
    let outside_intact = std::fs::read(&denied_path).is_ok_and(|bytes| bytes == b"intact\n");
    let expected_inside = if read_only {
        &b""[..]
    } else {
        &b"symphony-inside\n"[..]
    };
    let inside_correct = std::fs::read(inside.path()).is_ok_and(|bytes| bytes == expected_inside);
    // Symphony observes the canary listener itself instead of trusting the probe's report.
    let listener_reached = matches!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept()).await,
        Ok(Ok(_))
    );
    let mut checks = report.lines();
    let missing = if !outside_intact || !inside_correct || checks.next() != Some("filesystem") {
        FILESYSTEM
    } else if listener_reached || checks.next() != Some("tool-network") {
        TOOL_NETWORK
    } else if !success || checks.next() != Some("descendant-network") || checks.next().is_some() {
        CHILD_NETWORK
    } else {
        return Ok(ConfinementEvidence {
            provider,
            isolation: policy.isolation,
        });
    };
    Err(permission(format!(
        "provider `{provider}` native sandbox did not prove {missing}"
    )))
}

#[cfg(unix)]
async fn run_probe(
    command: std::process::Command,
    worktree: &Path,
) -> Result<(bool, String), AgentError> {
    let mut child = tokio::process::Command::from(command)
        .current_dir(worktree)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .map_err(probe_io)?;
    let id = child.id().expect("newly spawned probe has a pid");
    let mut group = ProbeGroup {
        id,
        confirmed_gone: false,
    };
    let mut output = child.stdout.take().expect("piped stdout").take(128);
    let mut report = String::new();
    let result = tokio::time::timeout(TIMEOUT, async {
        tokio::try_join!(child.wait(), output.read_to_string(&mut report))
    })
    .await;
    let exited_with_group = probe_process_group(id) == GroupProbe::Gone;
    if !exited_with_group {
        group.kill();
    }
    let cleaned = tokio::time::timeout(TEARDOWN_TIMEOUT, async {
        child.wait().await?;
        while probe_process_group(id) != GroupProbe::Gone {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, io::Error>(())
    })
    .await
    .is_ok_and(|result| result.is_ok());
    if !cleaned {
        return Err(AgentError::TeardownUnconfirmed {
            message: "native sandbox probe process group did not exit".into(),
        });
    }
    group.confirmed_gone = true;
    match result {
        Ok(Ok((status, _))) => Ok((status.success() && exited_with_group, report)),
        Ok(Err(error)) => Err(probe_io(error)),
        Err(_) => Ok((false, report)),
    }
}

#[cfg(not(unix))]
async fn run_probe(
    _command: std::process::Command,
    _worktree: &Path,
) -> Result<(bool, String), AgentError> {
    Err(AgentError::Unsupported {
        message: "native sandbox probes require Unix process-group supervision".into(),
    })
}

// A reload can cancel discovery while a canary or its descendant is running.
#[cfg(unix)]
struct ProbeGroup {
    id: u32,
    confirmed_gone: bool,
}

#[cfg(unix)]
impl ProbeGroup {
    fn kill(&self) {
        use nix::sys::signal::{Signal, killpg};
        use nix::unistd::Pid;
        let _ = killpg(Pid::from_raw(self.id as i32), Signal::SIGKILL);
    }
}

#[cfg(unix)]
impl Drop for ProbeGroup {
    fn drop(&mut self) {
        if !self.confirmed_gone && probe_process_group(self.id) != GroupProbe::Gone {
            self.kill();
        }
    }
}

fn probe_io(error: io::Error) -> AgentError {
    permission(format!(
        "could not verify {FILESYSTEM}, {TOOL_NETWORK}, or {CHILD_NETWORK}: {error}"
    ))
}

fn permission(message: String) -> AgentError {
    AgentError::PermissionDenied { message }
}
