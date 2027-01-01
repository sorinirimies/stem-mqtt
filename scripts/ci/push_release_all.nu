#!/usr/bin/env nu
# Gate exactly one clean committed tree before pushing it to configured
# remotes. This script never creates commits or tags.
use release_source.nu [checked_out_commit]

export def release_snapshot [] {
    let status = (do { ^git status --porcelain=v1 --untracked-files=all --ignore-submodules=none } | complete)
    if $status.exit_code != 0 { error make {msg: "could not inspect Git working tree"} }
    if ($status.stdout | is-not-empty) {
        error make {msg: "release requires a clean working tree, including untracked files"}
    }
    let branch = (do { ^git symbolic-ref --quiet --short HEAD } | complete)
    if $branch.exit_code != 0 or ($branch.stdout | str trim | is-empty) {
        error make {msg: "release requires an attached branch"}
    }
    { branch: ($branch.stdout | str trim), sha: (checked_out_commit) }
}

export def ensure_unchanged [before: record] {
    let after = (release_snapshot)
    if $after != $before {
        error make {msg: "release branch or commit changed while the quality gate ran"}
    }
}

# Push annotated tags only when their captured tag object peels to the tested
# commit. Object IDs, not mutable local tag refs, are used as push sources.
export def tested_tag_refspecs [sha: string] {
    let listing = (do { ^git for-each-ref '--format=%(refname)' refs/tags } | complete)
    if $listing.exit_code != 0 { error make {msg: "could not enumerate local tags"} }
    mut selected = []
    for tag in ($listing.stdout | lines | where {|line| $line != "" }) {
        let object = (do { ^git rev-parse --verify $"($tag)^{object}" } | complete)
        if $object.exit_code != 0 { error make {msg: $"could not resolve local tag ($tag)"} }
        let oid = ($object.stdout | str trim)
        let kind = (do { ^git cat-file -t $oid } | complete)
        if $kind.exit_code != 0 { error make {msg: $"could not inspect local tag ($tag)"} }
        if ($kind.stdout | str trim) != 'tag' { continue }
        let peeled = (do { ^git rev-parse --verify $"($oid)^{commit}" } | complete)
        if $peeled.exit_code == 0 and ($peeled.stdout | str trim) == $sha {
            $selected = ($selected | append $"($oid):($tag)")
        }
    }
    $selected
}

def main [] {
    # The first snapshot precedes even formatting in the quality gate. The
    # second catches files or commits created while the gate is running.
    let before = (release_snapshot)
    ^just check-release
    if $env.LAST_EXIT_CODE != 0 { error make {msg: "release quality gate failed"} }
    ensure_unchanged $before
    let refspec = $"($before.sha):refs/heads/($before.branch)"
    let tags = (tested_tag_refspecs $before.sha)
    mut skipped = []
    mut failed = []
    mut attempted = 0
    for remote in [origin gitea-microlab gitea-starscream gitea-nexus-lab] {
        let configured = (do { ^git remote get-url $remote } | complete)
        if $configured.exit_code != 0 {
            print $"↷ skipping ($remote) \(not configured here)"
            $skipped = ($skipped | append $remote)
        } else {
            $attempted = $attempted + 1
            # Pin the tested source even if the local branch changes later.
            let result = (do { ^git push $remote $refspec ...$tags } | complete)
            if ($result.stdout | is-not-empty) { print $result.stdout }
            if ($result.stderr | is-not-empty) { print --stderr $result.stderr }
            if $result.exit_code != 0 { $failed = ($failed | append $remote) }
        }
    }
    if ($skipped | is-not-empty) { print $"ℹ️  Skipped \(not configured): ($skipped | str join ', ')" }
    if ($failed | is-not-empty) {
        print --stderr $"⚠️  Failed to push to: ($failed | str join ', ')"
        exit 1
    }
    if $attempted == 0 {
        print --stderr "❌ No configured release remotes; nothing was pushed."
        exit 1
    }
    print "✅ Tested commit and matching annotated tags pushed to configured remotes."
}
