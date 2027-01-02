#!/usr/bin/env nu
# Refuse to publish release assets that disagree with what consumers can already pin.
#
# Two ways a release can corrupt a pinned URL:
#   * a manual `workflow_dispatch` source override builds a different commit than the tag;
#   * re-running a release replaces an asset that a Blood package (or any consumer) already pins
#     by digest.
# The decision itself is pure (`plan_publish`) and unit-tested; `main` only fetches the facts.
#
# Usage: RELEASE_TAG=v1.2.3 RELEASE_SHA=<sha> nu scripts/ci/verify_release_publish.nu artifacts
use std/assert

# One entry per file we are about to upload.
export def local_assets [dir: path]: nothing -> list<record<name: string, sha: string>> {
    (ls $dir | where type == file | each {|file|
        let name = ($file.name | path basename)
        # The tag manifest is not itself an asset; checksum/pin metadata travels with its sibling.
        {name: $name, sha: (sha256sum $file.name | split row " " | first)}
    } | sort-by name)
}

# `existing` is what the release already holds: name plus GitHub's `digest` field when present.
export def plan_publish [
    tag: string
    manifest: string        # package.blood as committed at the tag
    local: list<record<name: string, sha: string>>
    existing: list<record<name: string, digest: string>>
    archive: string         # the native archive asset name
]: nothing -> record<problems: list<string>> {
    mut problems = []
    let pinned = ($manifest | parse --regex 'sha256:\s*"(?<sha>[0-9a-f]{64})"' | get -o 0.sha)
    let built = ($local | where name == $archive | get -o 0.sha)
    if $built == null {
        $problems = ($problems | append $"($archive) is missing from the release artifacts")
    } else if $pinned != null and $pinned != $built {
        $problems = ($problems | append $"the manifest at ($tag) pins ($pinned) but this build produced ($built); a tag's pinned bytes may not change")
    }
    for asset in $local {
        let held = ($existing | where name == $asset.name | get -o 0)
        if $held != null {
            # `sha256:<hex>` from the API; an asset uploaded before digests existed has none.
            let previous = ($held.digest | default "" | str replace "sha256:" "")
            if $previous == "" {
                $problems = ($problems | append $"($asset.name) already exists on ($tag) without a recorded digest, so the upload cannot be proven idempotent; delete it deliberately or publish a new tag")
            } else if $previous != $asset.sha {
                $problems = ($problems | append $"($asset.name) already exists on ($tag) with different bytes ($previous); release assets are write-once for pinned consumers")
            }
        }
    }
    {problems: $problems}
}

def gh-json [endpoint: string] {
    let out = (do { ^gh api $endpoint } | complete)
    if $out.exit_code != 0 { error make {msg: $"gh api ($endpoint) failed: ($out.stderr | str trim)"} }
    $out.stdout | from json
}

def main [dir: path] {
    let tag = ($env.RELEASE_TAG? | default "")
    let sha = ($env.RELEASE_SHA? | default "")
    if $tag == "" or $sha == "" { error make {msg: "set RELEASE_TAG and RELEASE_SHA"} }
    let repo = ($env.GITHUB_REPOSITORY? | default "")
    if $repo == "" { error make {msg: "set GITHUB_REPOSITORY"} }

    # The tagged manifest is the authority, never the checkout of an override.
    let manifest = (do { ^gh api $"repos/($repo)/contents/packages/blood/stem_mqtt/package.blood?ref=($tag)" -H "Accept: application/vnd.github.raw" } | complete)
    if $manifest.exit_code != 0 {
        error make {msg: $"cannot read package.blood at ($tag): ($manifest.stderr | str trim)"}
    }
    let release = (gh-json $"repos/($repo)/releases/tags/($tag)")
    let existing = ($release.assets | each {|asset| {name: $asset.name, digest: ($asset.digest? | default "")} })
    let plan = (plan_publish $tag $manifest.stdout (local_assets $dir) $existing (libmqtt_blood_facade-linux-x64.tar.gz))
    if ($plan.problems | is-not-empty) {
        error make {msg: ($plan.problems | each {|p| $"refusing to publish: ($p)" } | str join (char nl))}
    }
    print $"✅ publication is safe: ($tag) at ($sha), ($existing | length) existing assets left untouched"
}
