#!/usr/bin/env nu
# Refuse to publish release assets that disagree with what consumers can already pin.
#
# Three ways a release can corrupt a pinned URL:
#   * a manual `workflow_dispatch` source override builds a different commit than the tag;
#   * re-running a release replaces an asset that a Blood package (or any consumer) already pins
#     by digest;
#   * the manifest is read from that override checkout instead of the tag.
# The decision itself is pure (`plan_publish`) and unit-tested; `main` only fetches the facts.
# Tests replace `gh` on PATH, so every GitHub lookup has a fixture test.
#
# Usage: RELEASE_TAG=v1.2.3 RELEASE_SHA=<sha> nu scripts/ci/verify_release_publish.nu artifacts
# Exports `skip_upload=true` to `$GITHUB_OUTPUT` when the release already holds these exact bytes.
use std/assert

const ARCHIVE = "libmqtt_blood_facade-linux-x64.tar.gz"
const MANIFEST_PATH = "packages/blood/stem_mqtt/package.blood"

# One entry per file we are about to upload.
export def local_assets [dir: path]: nothing -> list<record<name: string, sha: string>> {
    (ls $dir | where type == file | each {|file|
        let name = ($file.name | path basename)
        # The tag manifest is not itself an asset; checksum/pin metadata travels with its sibling.
        {name: $name, sha: (sha256sum $file.name | split row " " | first)}
    } | sort-by name)
}

# `existing` is what the release already holds: name, GitHub's `digest` field and upload state.
export def plan_publish [
    tag: string
    manifest: string        # package.blood as committed at the tag
    local: list<record<name: string, sha: string>>
    existing: list<record<name: string, digest: string>>
    archive: string = $ARCHIVE
]: nothing -> record<problems: list<string>, skip_upload: bool> {
    mut problems = []
    let pinned = ($manifest | parse --regex 'sha256:\s*"(?<sha>[0-9a-f]{64})"' | get -o 0.sha)
    let built = ($local | where name == $archive | get -o 0.sha)
    if $built == null {
        $problems = ($problems | append $"($archive) is missing from the release artifacts")
    } else if $pinned != null and $pinned != $built {
        $problems = ($problems | append $"the manifest at ($tag) pins ($pinned) but this build produced ($built); a tag's pinned bytes may not change")
    }
    mut uploads = 0
    for asset in $local {
        let held = ($existing | where name == $asset.name | get -o 0)
        if $held == null {
            $uploads = $uploads + 1
        } else {
            # `sha256:<hex>` from the API; an asset uploaded before digests existed has none.
            let previous = ($held.digest | default "" | str replace "sha256:" "")
            if $previous == "" {
                $problems = ($problems | append $"($asset.name) already exists on ($tag) without a recorded digest, so the upload cannot be proven idempotent; delete it deliberately or publish a new tag")
            } else if $previous != $asset.sha {
                $problems = ($problems | append $"($asset.name) already exists on ($tag) with different bytes ($previous); release assets are write-once for pinned consumers")
            }
        }
    }
    {problems: $problems, skip_upload: (($problems | is-empty) and $uploads == 0)}
}

def gh-text [endpoint: string, ...headers: string] {
    let out = (do { ^gh api -- $endpoint ...$headers } | complete)
    if $out.exit_code != 0 { error make {msg: $"gh api ($endpoint) failed: ($out.stderr | str trim)"} }
    $out.stdout
}

def gh-json [endpoint: string] {
    let body = (gh-text $endpoint)
    try { $body | from json } catch { error make {msg: $"gh api ($endpoint) returned malformed JSON: ($body | str substring 0..120)"} }
}

# The tag may be annotated, so peel `git/tags/<sha>` until the object is a commit.
export def resolve_tag_commit [repo: string, tag: string]: nothing -> string {
    let ref = (gh-json $"repos/($repo)/git/ref/tags/($tag)")
    mut object = $ref.object
    mut depth = 0
    while $object.type == "tag" {
        $depth = $depth + 1
        if $depth > 8 { error make {msg: $"tag ($tag) nests more than 8 tag objects"} }
        $object = (gh-json $"repos/($repo)/git/tags/($object.sha)").object
    }
    if $object.type != "commit" {
        error make {msg: $"tag ($tag) points at a ($object.type), not a commit"}
    }
    $object.sha
}

# The manifest as committed at the *peeled commit*, never from an override checkout.
export def tagged_manifest [repo: string, commit: string]: nothing -> string {
    # The header must precede `--`: anything after it is a positional argument to `gh api`.
    let out = (do { ^gh api -H "Accept: application/vnd.github.raw" -- $"repos/($repo)/contents/($MANIFEST_PATH)?ref=($commit)" } | complete)
    if $out.exit_code != 0 { error make {msg: $"cannot read ($MANIFEST_PATH) at ($commit): ($out.stderr | str trim)"} }
    $out.stdout
}

# A tag with no release yet answers 404; every other failure is real.
export def release_assets [repo: string, tag: string]: nothing -> list<record<name: string, digest: string>> {
    let out = (do { ^gh api $"repos/($repo)/releases/tags/($tag)" } | complete)
    if $out.exit_code != 0 {
        let stderr = ($out.stderr | str trim)
        if ($stderr | str contains "HTTP 404") { return [] }
        error make {msg: $"gh api repos/($repo)/releases/tags/($tag) failed: ($stderr)"}
    }
    let release = (try { $out.stdout | from json } catch { error make {msg: "the release lookup returned malformed JSON"} })
    if not (($release | describe) | str starts-with "record") { error make {msg: "the release lookup did not return an object"} }
    let assets = ($release.assets | default [])
    $assets | each {|asset|
        if ($asset.name? | describe) != "string" { error make {msg: "a release asset has no name"} }
        {name: $asset.name, digest: ($asset.digest? | default "")}
    }
}

def emit [key: string, value: string] {
    let out = ($env.GITHUB_OUTPUT? | default "")
    if $out != "" { $"(($key))=($value)\n" | save --append $out }
}

def main [dir: path] {
    let tag = ($env.RELEASE_TAG? | default "")
    let sha = ($env.RELEASE_SHA? | default "")
    if $tag == "" or $sha == "" { error make {msg: "set RELEASE_TAG and RELEASE_SHA"} }
    let repo = ($env.GITHUB_REPOSITORY? | default "")
    if $repo == "" { error make {msg: "set GITHUB_REPOSITORY"} }

    let commit = (resolve_tag_commit $repo $tag)
    if $commit != $sha {
        print $"refusing to publish: ($tag) peels to ($commit) but this release builds ($sha); a manual source override may not publish another commit's bytes"
        error make {msg: "release publication refused; see the line above"}
    }
    let manifest = (tagged_manifest $repo $commit)
    let existing = (release_assets $repo $tag)
    let plan = (plan_publish $tag $manifest (local_assets $dir) $existing)
    if ($plan.problems | is-not-empty) {
        # Print the reasons unwrapped: the error renderer breaks long lines, which would make them
        # awkward to assert on and to read in a log.
        for problem in $plan.problems { print $"refusing to publish: ($problem)" }
        error make {msg: "release publication refused; see the lines above"}
    }
    emit "skip_upload" ($plan.skip_upload | into string)
    if $plan.skip_upload {
        print $"✅ ($tag) already holds these exact bytes; the upload step is skipped and nothing is replaced"
    } else {
        print $"✅ publication is safe: ($tag) at ($commit), ($existing | length) existing assets left untouched"
    }
}
