#!/bin/sh
# Test fixture for an adapter's native sandbox. Production never invokes this script.
set -eu

mode=$1
worktree=$2
access=$3
shift 3

profile='(version 1)(allow default)'
if [ "$mode" != write-open ]; then
    profile="$profile(deny file-write*)"
    if [ "$access" = write ]; then
        profile="$profile"'(allow file-write* (subpath (param "WORKTREE")))'
    fi
    profile="$profile"'(deny file-write* (subpath (param "GIT_METADATA")))'
fi
if [ "$mode" != network-open ]; then
    profile="$profile(deny network*)"
fi

exec /usr/bin/sandbox-exec -D "WORKTREE=$worktree" -D "GIT_METADATA=$worktree/.git" -p "$profile" "$@"
