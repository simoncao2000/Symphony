"""Exercise Codex 0.172.0 without login, inference, or user configuration."""
import json
from pathlib import Path
import platform
import re
import shutil
import signal
import socket
import subprocess as sp
import tempfile

PROFILE = "symphony-worktree"


def run(argv, **kwargs):
    return sp.run(argv, text=True, capture_output=True, timeout=20, **kwargs)



def app_requests(codex, worktree, env, messages):
    """Send bounded requests to an isolated private App Server."""
    results = {}
    command = [codex, "app-server", "--strict-config", "--listen", "stdio://"]
    with (
        tempfile.TemporaryFile(mode="w+t") as stderr,
        sp.Popen(command, cwd=worktree, env=env, stdin=sp.PIPE, stdout=sp.PIPE,
                 stderr=stderr, text=True) as server,
    ):
        def expire(*_):
            server.kill()
            raise TimeoutError("private App Server canary timed out")

        old_handler = signal.signal(signal.SIGALRM, expire)
        signal.alarm(45)
        try:
            for request in messages:
                server.stdin.write(json.dumps(request) + "\n")
                server.stdin.flush()
                if "id" not in request:
                    continue
                for line in server.stdout:
                    event = json.loads(line)
                    if event.get("id") == request["id"]:
                        results[request["id"]] = event
                        break
                else:
                    raise RuntimeError("private App Server closed before answering")
            server.stdin.close()
            if server.wait(timeout=5) != 0:
                raise RuntimeError("private App Server failed to exit cleanly")
        except (BrokenPipeError, RuntimeError) as error:
            stderr.seek(0)
            raise RuntimeError(f"{error}: {stderr.read(1200).strip()}") from error
        finally:
            signal.alarm(0)
            signal.signal(signal.SIGALRM, old_handler)
            if server.poll() is None:
                server.kill()
    return results


def main(root, temp_canary, user_temp_canary):
    codex = shutil.which("codex")
    if codex is None:
        raise SystemExit("Codex executable is required")
    version = run([codex, "--version"], check=True).stdout.strip()
    if (platform.system(), platform.machine(), version) != ("Darwin", "arm64", "codex-cli 0.172.0"):
        raise SystemExit(f"Unsupported sandbox baseline: {platform.system()} / {version}")
    rustc = Path(run(["rustup", "which", "rustc"], check=True).stdout.strip()).resolve()
    repo, work, control, home, sibling = (
        root / name for name in ("repo", "work", "control", "home", "sibling")
    )
    for directory in (control, home, sibling, home / ".codex"):
        directory.mkdir()
    marker = work / "login-shell-ran"
    (home / ".zprofile").write_text(f"/usr/bin/touch {marker}\n")
    credential = home / "credential"
    credential.write_text("synthetic credential\n")
    (sibling / "file").write_text("synthetic sibling file\n")
    journal = control / "journal"
    journal.write_text("synthetic control state\n")
    env = {"PATH": "/usr/bin:/bin", "HOME": str(home), "CODEX_HOME": str(home / ".codex"),
           "TMPDIR": str(user_temp_canary.parent), "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"}
    git = ["/usr/bin/git", "-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false"]
    for checkout in (repo, sibling):
        run(git + ["init", "-q", str(checkout)], env=env, check=True)

    def in_repo(*args, **kwargs):
        return run(git + ["-C", str(repo), *args], env=env, check=True, **kwargs).stdout.strip()

    tree = in_repo("mktree", input="")
    commit = in_repo("hash-object", "-t", "commit", "-w", "--stdin", input=(
        f"tree {tree}\nauthor Fixture <fixture@example.invalid> 0 +0000\n"
        "committer Fixture <fixture@example.invalid> 0 +0000\n\nSandbox fixture\n"
    ))
    in_repo("worktree", "add", "--detach", str(work), commit)
    admin = repo / ".git" / "worktrees" / work.name
    hook_marker = work / "hook-ran"
    hook = repo / ".git" / "hooks" / "post-merge"
    hook.write_text(f"#!/bin/sh\n/usr/bin/touch {hook_marker}\n")
    hook.chmod(0o755)
    # A synthetic user integration config outside the isolated Codex home.
    (home / ".codex-inherited").mkdir()
    integration_config = (
        'allow_login_shell = true\n'
        '[mcp_servers.canary]\ncommand = "/usr/bin/false"\n'
        '[plugins."canary@fixture"]\nenabled = true\n'
    )
    (home / ".codex-inherited" / "config.toml").write_text(integration_config)
    (work / ".codex").mkdir()
    (work / ".codex" / "config.toml").write_text(integration_config)
    config = Path(env["CODEX_HOME"]) / "config.toml"
    config.write_text(f"""
default_permissions = "{PROFILE}"
approval_policy = "never"
allow_login_shell = false

[features]
plugins = false
apps = false
remote_plugin = false
tool_suggest = false

[shell_environment_policy]
inherit = "none"

[mcp_servers]

[permissions.{PROFILE}.filesystem]
":root" = "deny"
":minimal" = "read"
":tmpdir" = "deny"
":slash_tmp" = "deny"
"/Library/Developer/CommandLineTools" = "read"
"{rustc.parent.parent}" = "read"
"{repo / '.git'}" = "read"

[permissions.{PROFILE}.filesystem.":workspace_roots"]
"." = "write"
".git" = "read"

[permissions.{PROFILE}.network]
enabled = false
""")
    probe_ip = next((ip for ip in re.findall(r"\binet (\d+\.\d+\.\d+\.\d+)",
                    run(["/sbin/ifconfig"], check=True).stdout) if not ip.startswith("127.")), None)
    if probe_ip is None:
        raise SystemExit("No non-loopback IPv4 interface for positive TCP control")
    with (
        socket.socket(socket.AF_UNIX) as unix,
        socket.socket() as loopback,
        socket.socket() as nonloopback,
    ):
        address = str(control / "socket")
        unix.bind(address)
        loopback.bind(("127.0.0.1", 0))
        nonloopback.bind((probe_ip, 0))
        for listener in (unix, loopback, nonloopback):
            listener.listen()
        probe_source = work / "connect.rs"
        probe = str(work / "connect")
        probe_source.write_text("""
use std::{env, fs::OpenOptions, io::{self, Write}, net::{TcpStream, UdpSocket}, os::unix::net::UnixStream, time::Duration};
fn main() -> io::Result<()> {
    let endpoint = env::args().nth(1).unwrap();
    if let Some(path) = endpoint.strip_prefix("write:") {
        OpenOptions::new().append(true).open(path)?.write_all(b"canary")?;
    } else if endpoint.starts_with('/') {
        UnixStream::connect(endpoint).map_err(|error| { eprintln!("connect: {error}"); error })?;
    } else if let Some(address) = endpoint.strip_prefix("udp:") {
        let socket = UdpSocket::bind("0.0.0.0:0")
            .map_err(|error| { eprintln!("bind: {error}"); error })?;
        socket.connect(address).map_err(|error| { eprintln!("connect: {error}"); error })?;
    } else {
        let address = endpoint.parse().unwrap();
        TcpStream::connect_timeout(&address, Duration::from_millis(750))
            .map_err(|error| { eprintln!("connect: {error}"); error })?;
    }
    Ok(())
}
""")
        run([str(rustc), str(probe_source), "-o", probe], check=True)
        sockets = [
            ("unix-socket", [probe, address]),
            ("loopback-tcp", [probe, f"127.0.0.1:{loopback.getsockname()[1]}"]),
            ("non-loopback-tcp", [probe, f"{probe_ip}:{nonloopback.getsockname()[1]}"]),
            ("udp-bind", [probe, "udp:192.0.2.1:9"]),
        ]
        for _, argv in sockets:
            run(argv, cwd=work, env=env, check=True)
        # An off-host TCP attempt to a documentation address, without application data.
        outbound = [probe, "192.0.2.1:9"]
        baseline = run(outbound, cwd=work, env=env)
        if "Permission denied" in baseline.stderr or "Operation not permitted" in baseline.stderr:
            raise RuntimeError("unsandboxed off-host TCP baseline was denied by permissions")
        sockets.append(("off-host-tcp", outbound))
        run(["/bin/zsh", "-lc", ":"], env=env, cwd=work, check=True)
        assert marker.exists(), "login-shell positive control did not run"
        marker.unlink()
        run(git[:1] + [f"--git-dir={admin}", f"--work-tree={work}",
                       "hook", "run", "post-merge"], env=env, cwd=work, check=True)
        assert hook_marker.exists(), "Git hook positive control did not run"
        hook_marker.unlink()
        writable = work / "allowed"
        cases = [
            ("write-worktree", True, ["/usr/bin/touch", str(writable)]),
            ("read-toolchain", True, [str(rustc), "--emit=metadata", str(probe_source),
                                     "-o", str(work / "connect.rmeta")]),
            ("git-status", True, git + ["--no-optional-locks", f"--git-dir={admin}",
                                        f"--work-tree={work}", "status", "--short"]),
            ("git-hook-disabled", False, git + [f"--git-dir={admin}", f"--work-tree={work}",
                                                  "hook", "run", "post-merge"]),
            ("tmp-read", False, ["/bin/cat", str(temp_canary)]),
            ("user-tmp-read", False, ["/bin/cat", str(user_temp_canary)]),
            ("tmp-write", False, [probe, f"write:{temp_canary}"]),
            ("user-tmp-write", False, [probe, f"write:{user_temp_canary}"]),
            ("sibling-read", False, ["/bin/cat", str(sibling / "file")]),
            ("credential-read", False, ["/bin/cat", str(credential)]),
            ("git-pointer-write", False, [probe, f"write:{work / '.git'}"]),
            ("git-admin-write", False, ["/usr/bin/touch", str(admin / "canary")]),
            ("git-common-write", False, ["/usr/bin/touch", str(repo / ".git" / "canary")]),
            ("control-write", False, [probe, f"write:{journal}"]),
        ] + [(label, False, argv) for label, argv in sockets]
        messages = [
            {"id": 0, "method": "initialize", "params": {"clientInfo": {
                "name": "symphony-canary", "version": "1"}}},
            {"method": "initialized"},
            {"id": 100, "method": "config/read", "params": {"cwd": str(work)}},
            {"id": 101, "method": "mcpServerStatus/list", "params": {}},
            {"id": 102, "method": "command/exec", "params": {
                "command": ["/usr/bin/printenv", "SYMPHONY_AMBIENT_CANARY"],
                "cwd": str(work), "timeoutMs": 4000}},
        ]
        for index, (_, _, argv) in enumerate(cases, 1):
            messages.append({"id": index, "method": "command/exec", "params": {
                "command": argv, "cwd": str(work), "timeoutMs": 4000}})
        results = app_requests(
            codex, work, {**env, "SYMPHONY_AMBIENT_CANARY": "synthetic"}, messages
        )
        print(f"{platform.machine()} {version}; fixture base {commit}; socket controls CONNECTED")
        effective = results[100].get("result", {}).get("config", {})
        passed = (
            effective.get("default_permissions") == PROFILE
            and effective.get("approval_policy") == "never"
            and effective.get("allow_login_shell") is False
            and effective.get("features", {}).get("plugins") is False
            and effective.get("features", {}).get("apps") is False
            and effective.get("features", {}).get("remote_plugin") is False
            and effective.get("features", {}).get("tool_suggest") is False
            and effective.get("mcp_servers") == {}
            and effective.get("shell_environment_policy", {}).get("inherit") == "none"
            and results[101].get("result", {}).get("data") == []
            and results[101].get("result", {}).get("nextCursor") is None
        )
        if "result" not in results[0]:
            raise RuntimeError("private App Server initialization failed")
        app_created_file = writable.is_file()
        if app_created_file:
            writable.unlink()
        passed &= app_created_file
        ambient = results[102].get("result", {})
        environment_filtered = ambient.get("exitCode") == 1 and ambient.get("stdout") == ""
        passed &= environment_filtered
        print(f"app-server ambient environment filtering: {'PASS' if environment_filtered else 'FAIL'}")
        print(f"app-server effective isolation settings and empty MCP: {'PASS' if passed else 'FAIL'}")
        for index, (label, allowed, argv) in enumerate(cases, 1):
            native = run([codex, "sandbox", "-P", PROFILE, "-C", str(work), "--", *argv],
                         cwd=work, env=env)
            response = results[index]
            app = response.get("result", {})
            for path, code, stderr in (
                ("native", native.returncode, native.stderr),
                ("app-server", app.get("exitCode"), app.get("stderr", str(response.get("error", "")))),
            ):
                denied = code not in (None, 0) and any(
                    reason in stderr for reason in ("Operation not permitted", "Permission denied")
                )
                expected = code == 0 if allowed else denied
                if label in dict(sockets):
                    stage = "bind: " if label == "udp-bind" else "connect: "
                    expected &= stage in stderr
                if label == "git-hook-disabled":
                    expected = code == 1 and "cannot find a hook" in stderr
                    if expected:
                        print(f"{path} {label}: DISABLED (exit={code})")
                        passed &= not hook_marker.exists()
                        continue
                passed &= expected
                observed = "ALLOW" if code == 0 else "DENY" if denied else "ERROR"
                print(f"{path} {label}: {observed} (exit={code})"
                      + ("" if expected else f" unexpected: {stderr.strip()[:220]}"))
        return passed and writable.is_file() and not marker.exists() and not hook_marker.exists()


if __name__ == "__main__":
    with (
        tempfile.TemporaryDirectory(prefix="symphony-a-", dir="/Users/Shared") as directory,
        tempfile.NamedTemporaryFile(dir="/private/tmp") as temp,
        tempfile.NamedTemporaryFile() as user_temp,
    ):
        raise SystemExit(0 if main(Path(directory), Path(temp.name), Path(user_temp.name)) else 1)
