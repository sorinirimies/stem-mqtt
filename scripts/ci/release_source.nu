#!/usr/bin/env nu
# Capture the already-checked-out source commit once for every release job.
# Emit only a GitHub/Gitea Actions output line on success.
export def checked_out_commit []: nothing -> string {
    let result = (do { ^git rev-parse --verify 'HEAD^{commit}' } | complete)
    let sha = ($result.stdout | str trim)
    if $result.exit_code != 0 or not ($sha =~ '^([0-9a-f]{40}|[0-9a-f]{64})$') {
        error make {msg: "release source is not an immutable Git commit"}
    }
    $sha
}

def main [] {
    print $"sha=(checked_out_commit)"
}
