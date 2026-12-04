#!/bin/sh
# Test fixture for an adapter's native sandbox. Production never invokes this script.
set -eu

mode=$1
worktree=$2
access=$3
shift 3

profile='(version 1)(deny default)(allow process-exec process-fork)(allow sysctl-read)
(allow signal process-info* (target same-sandbox))
(allow file-read* (literal "/") (subpath "/bin") (subpath "/usr/bin") (subpath "/usr/lib")
  (subpath "/System/Library") (subpath "/dev") (subpath (param "WORKTREE")))'
# Seatbelt without deny-default: LaunchServices can start apps outside the sandbox.
if [ "$mode" = launch-open ]; then
    profile='(version 1)(allow default)(deny network*)(deny file-write*)
(allow file-write* (literal "/dev/null"))
(deny file-read* (subpath (param "TMP")))(allow file-read* (subpath (param "WORKTREE")))'
fi
if [ "$mode" = read-open ]; then
    profile="$profile(allow file-read*)"
fi
if [ "$mode" = write-open ]; then
    profile="$profile(allow file-write*)"
elif [ "$access" = write ]; then
    profile="$profile"'(allow file-write* (subpath (param "WORKTREE")))
        (deny file-write* (subpath (param "GIT_METADATA")))'
fi
if [ "$mode" = network-open ]; then
    profile="$profile(allow network*)"
fi

tmp=$(cd "${TMPDIR:-/tmp}" && pwd -P)
exec /usr/bin/sandbox-exec -D "TMP=$tmp" -D "WORKTREE=$worktree" -D "GIT_METADATA=$worktree/.git" -p "$profile" "$@"
