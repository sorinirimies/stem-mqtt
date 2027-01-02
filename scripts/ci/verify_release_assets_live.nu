#!/usr/bin/env nu
# Re-read the published release and prove the live assets are the bytes we built.
#
# `verify_release_publish.nu` decides before the upload; an asset created or changed between that
# decision and the upload would slip past it. This runs after `Create GitHub Release` and before any
# registry publication job, so a mismatch stops the release instead of shipping.
#
# Usage: RELEASE_TAG=v1.2.3 nu scripts/ci/verify_release_assets_live.nu artifacts
use std/assert
use ./verify_release_publish.nu release_assets

export def check_live [
    tag: string
    local: list<record<name: string, sha: string>>
    live: list<record<name: string, digest: string>>
]: nothing -> list<string> {
    mut problems = []
    for asset in $local {
        let held = ($live | where name == $asset.name | get -o 0)
        if $held == null {
            $problems = ($problems | append $"($asset.name) is missing from release ($tag) although it was uploaded")
        } else {
            let digest = ($held.digest | default "" | str replace "sha256:" "")
            if $digest != $asset.sha {
                $problems = ($problems | append $"($asset.name) is live as ($digest), not ($asset.sha); refuse to publish registries against it")
            }
        }
    }
    $problems
}

def main [dir: path] {
    let tag = ($env.RELEASE_TAG? | default "")
    if $tag == "" { error make {msg: "set RELEASE_TAG"} }
    let repo = ($env.GITHUB_REPOSITORY? | default "")
    if $repo == "" { error make {msg: "set GITHUB_REPOSITORY"} }
    let local = (ls $dir | where type == file | each {|file|
        {name: ($file.name | path basename), sha: (sha256sum $file.name | split row " " | first)}
    } | sort-by name)
    let live = (release_assets $repo $tag)
    let problems = (check_live $tag $local $live)
    if ($problems | is-not-empty) {
        for problem in $problems { print $"refusing to continue: ($problem)" }
        error make {msg: "the live release does not match the build; see the lines above"}
    }
    print $"✅ ($tag) holds the built bytes for all ($local | length) artifacts"
}
