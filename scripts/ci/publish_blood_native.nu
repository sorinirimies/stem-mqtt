#!/usr/bin/env nu
# Publish the prebuilt Blood archive to a dedicated, write-once native release.
#
# The package pins `releases/download/<native-tag>/<asset>` by SHA-256, so that URL must never
# change bytes. This script therefore never deletes or clobbers an asset: it creates a draft, uploads
# only names that do not exist yet, and accepts an existing asset solely when it is `uploaded` and
# its digest is identical. A duplicate-name response is re-read, not retried blindly. The draft is
# published only after both assets verify, and the public URL is downloaded once more to prove the
# digest before anyone pins it.
#
# Dry run by default. `--execute` performs the GitHub writes (the only caller that should pass it is
# a maintainer running this by hand; no workflow invokes it).
#
# Usage:
#   nu scripts/ci/publish_blood_native.nu --tag blood-native-v1 --archive target/blood-native/libmqtt_blood_facade-linux-x64.tar.gz
#   nu scripts/ci/publish_blood_native.nu ... --execute
use std/assert

const ASSET = "libmqtt_blood_facade-linux-x64.tar.gz"

# What to do about one asset, given what the release already holds.
#
#   absent, or `uploaded` with the same digest -> "skip"
#   uploaded with other bytes / a digest we cannot read -> "error"
#   any other state (e.g. still `starter`)   -> "error"
#   several assets with the same name        -> "error"
export def plan_asset [
    asset: string
    sha: string
    existing: list<record<name: string, digest: string, state: string>>
]: nothing -> record<action: string, reason: string> {
    let held = ($existing | where name == $asset)
    if ($held | is-empty) { return {action: "skip-absent", reason: $"($asset) is not published yet"} }
    if ($held | length) > 1 {
        return {action: "error", reason: $"($asset) appears ($held | length) times on the release; resolve it deliberately"}
    }
    let entry = ($held | first)
    if ($entry.state | default "") != "uploaded" {
        return {action: "error", reason: $"($asset) is in state ($entry.state); only a completed upload can be trusted"}
    }
    let previous = ($entry.digest | default "" | str replace "sha256:" "")
    if $previous == "" {
        return {action: "error", reason: $"($asset) has no recorded digest, so it cannot be proven to hold these bytes"}
    }
    if $previous != $sha {
        return {action: "error", reason: $"($asset) already holds ($previous); a write-once URL may not change bytes — publish a new native tag"}
    }
    {action: "skip", reason: $"($asset) already holds these bytes"}
}

def gh-json [endpoint: string] {
    let out = (do { ^gh api $endpoint } | complete)
    if $out.exit_code != 0 { error make {msg: $"gh api ($endpoint) failed: ($out.stderr | str trim)"} }
    try { $out.stdout | from json } catch { error make {msg: $"gh api ($endpoint) returned malformed JSON"} }
}

def assets-of [repo: string, release: int]: nothing -> list<record<name: string, digest: string, state: string>> {
    (gh-json $"repos/($repo)/releases/($release)/assets") | each {|asset|
        {name: $asset.name, digest: ($asset.digest? | default ""), state: ($asset.state? | default "")}
    }
}

def upload [repo: string, release: int, file: path]: nothing -> any {
    let out = (do { ^gh api --method POST -H "Accept: application/vnd.github+json" $"repos/($repo)/releases/($release)/assets?name=($file | path basename)" -f "label=" -f $"content=@($file)" } | complete)
    if $out.exit_code == 0 { return 0 }
    # A duplicate name is a race, not a failure: the caller re-reads the asset and compares digests.
    let stderr = ($out.stderr | str trim)
    if ($stderr | str contains "already_exists") or ($stderr | str contains "HTTP 422") { return 422 }
    error make {msg: $"uploading ($file | path basename) failed: ($stderr)"}
}

def main [
    --tag: string              # the dedicated native tag, e.g. blood-native-v1
    --archive: path            # the tested .tar.gz
    --execute                  # perform the GitHub writes; without it, print the plan only
    --repo: string = ""        # owner/repo, defaults to GITHUB_REPOSITORY
    --source-sha: string = ""  # the commit the archive was built from, recorded in the notes
    --public-url: string = ""  # override for the final download check (tests use file://)
] {
    let repo = if $repo == "" { $env.GITHUB_REPOSITORY? | default "" } else { $repo }
    if $repo == "" { error make {msg: "pass --repo or set GITHUB_REPOSITORY"} }
    if $tag == "" { error make {msg: "pass --tag with a dedicated native tag"} }
    if $archive == null { error make {msg: "pass --archive with the built .tar.gz"} }
    let archive = ($archive | path expand)
    if not ($archive | path exists) { error make {msg: $"archive not found: ($archive)"} }
    if not (($archive | path basename) == $ASSET) {
        error make {msg: $"asset must be named ($ASSET) because package.blood pins that name"}
    }
    let sha = (sha256sum $archive | split row " " | first)
    # The checksum file travels with the archive so a downloader can verify without this script.
    let checksum_file = ($archive | str replace --regex '\.tar\.gz$' '.tar.gz.sha256')
    $"($ASSET)  ($sha)\n" | save --force $checksum_file
    let files = [$archive $checksum_file]

    let head = (do { ^gh api $"repos/($repo)/git/ref/tags/($tag)" } | complete)
    if $head.exit_code != 0 { error make {msg: $"($tag) does not exist in ($repo); create the tag on the verified commit first"} }

    let existing_release = (do { ^gh api $"repos/($repo)/releases/tags/($tag)" } | complete)
    let planned = if $existing_release.exit_code != 0 {
        print $"plan: create a draft release for ($tag)"
        []
    } else {
        let release = ($existing_release.stdout | from json)
        let assets = (assets-of $repo $release.id)
        for file in $files {
            let plan = (plan_asset ($file | path basename) (sha256sum $file | split row " " | first) $assets)
            print $"plan: ($plan.action) — ($plan.reason)"
            if $plan.action == "error" { error make {msg: $plan.reason} }
        }
        $assets
    }
    let _ = $planned

    if not $execute {
        print $"dry run: would publish ($ASSET) ($sha) to ($tag) in ($repo)"
        print "re-run with --execute to perform the writes; no delete or clobber path exists"
        return
    }

    let release_id = if $existing_release.exit_code != 0 {
        let created = (do { ^gh api --method POST $"repos/($repo)/releases" -f $"tag_name=($tag)" -f $"name=($tag)" -f "draft=true" -f $"body=Prebuilt Blood facade archive. Source commit: ($source_sha)" } | complete)
        if $created.exit_code != 0 { error make {msg: $"creating the draft release failed: ($created.stderr | str trim)"} }
        (($created.stdout | from json).id)
    } else {
        (($existing_release.stdout | from json).id)
    }

    for file in $files {
        let name = ($file | path basename)
        let digest = (sha256sum $file | split row " " | first)
        let before = (assets-of $repo $release_id)
        let plan = (plan_asset $name $digest $before)
        if $plan.action == "error" { error make {msg: $plan.reason} }
        if $plan.action == "skip" { print $"kept: ($plan.reason)"; continue }
        let code = (upload $repo $release_id $file)
        if $code == 422 {
            # Lost a race with a concurrent publish: accept only the same bytes.
            let after = (assets-of $repo $release_id)
            let retry = (plan_asset $name $digest $after)
            if $retry.action == "error" {
                print $"refusing to publish: ($name) was created concurrently with other bytes: ($retry.reason)"
                error make {msg: "native publication refused; see the line above"}
            }
            if $retry.action == "skip" { print $"kept: ($retry.reason)"; continue }
            print $"refusing to publish: ($name) could not be uploaded and is not present with these bytes"
            error make {msg: "native publication refused; see the line above"}
        }
        print $"uploaded: ($name)"
    }

    let verified = (assets-of $repo $release_id)
    for file in $files {
        let name = ($file | path basename)
        let digest = (sha256sum $file | split row " " | first)
        let plan = (plan_asset $name $digest $verified)
        if $plan.action != "skip" { error make {msg: $"($name) did not verify after upload: ($plan.reason)"} }
    }
    print "both assets verify on the draft release"

    let published = (do { ^gh api --method PATCH $"repos/($repo)/releases/($release_id)" -f "draft=false" } | complete)
    if $published.exit_code != 0 { error make {msg: $"publishing the draft failed: ($published.stderr | str trim)"} }

    let url = if $public_url == "" { $"https://github.com/($repo)/releases/download/($tag)/($ASSET)" } else { $public_url }
    let scratch = (^mktemp -d | str trim)
    let downloaded = ($scratch | path join $ASSET)
    let fetched = (do { ^curl --silent --show-error --fail --location $url --output $downloaded } | complete)
    if $fetched.exit_code != 0 {
        rm -rf $scratch
        error make {msg: $"the public URL is not downloadable yet: ($fetched.stderr | str trim)"}
    }
    let public = (sha256sum $downloaded | split row " " | first)
    rm -rf $scratch
    if $public != $sha { error make {msg: $"the public URL serves ($public), not ($sha); do not pin it"} }
    print $"✅ ($tag) serves ($sha) at ($url)"
    print "next: nu scripts/ci/blood_native_archive.nu --enable --url <the URL above>"
}
