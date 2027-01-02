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
# GitHub's upload endpoint is not the REST listing URL: the release's `upload_url` on
# `uploads.github.com` takes the raw file body with a content type. Drafts are also invisible to
# `GET /releases/tags/{tag}`, so an interrupted run resumes by listing releases and matching the tag.
#
# Dry run by default. `--execute` performs the GitHub writes (only a maintainer runs it; no workflow
# invokes it).
#
# Usage:
#   nu scripts/ci/publish_blood_native.nu --tag blood-native-v1 \
#     --archive target/blood-native/libmqtt_blood_facade-linux-x64.tar.gz \
#     --source-sha "$(git rev-parse HEAD)"
use std/assert

const ASSET = "libmqtt_blood_facade-linux-x64.tar.gz"

# What to do about one asset, given what the release already holds.
export def plan_asset [
    asset: string
    sha: string
    existing: list<record<name: string, digest: string, state: string>>
]: nothing -> record<action: string, reason: string> {
    let held = ($existing | where name == $asset)
    if ($held | is-empty) { return {action: "upload", reason: $"($asset) is not published yet"} }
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

# Which release, if any, already carries this tag. Drafts are invisible to `releases/tags/{tag}`.
export def pick_release [
    tag: string
    releases: list<record<id: int, tag_name: string, draft: bool>>
]: nothing -> any {
    let matching = ($releases | where tag_name == $tag)
    if ($matching | is-empty) { return null }
    if ($matching | length) > 1 {
        error make {msg: $"($tag) has ($matching | length) releases; resolve the duplicates before publishing"}
    }
    $matching | first
}

def gh-json [endpoint: string] {
    let out = (do { ^gh api -- $endpoint } | complete)
    if $out.exit_code != 0 { error make {msg: $"gh api ($endpoint) failed: ($out.stderr | str trim)"} }
    try { $out.stdout | from json } catch { error make {msg: $"gh api ($endpoint) returned malformed JSON"} }
}

# The peeled commit of the tag, so the published bytes are bound to a known source revision.
export def tag_commit [repo: string, tag: string]: nothing -> string {
    let head = (do { ^gh api -- $"repos/($repo)/git/ref/tags/($tag)" } | complete)
    if $head.exit_code != 0 {
        if (($head.stderr | str trim) | str contains "HTTP 404") {
            error make {msg: $"($tag) does not exist in ($repo); create it on the verified commit first"}
        }
        error make {msg: $"reading ($tag) failed: ($head.stderr | str trim)"}
    }
    let ref = (try { $head.stdout | from json } catch { error make {msg: "the tag lookup returned malformed JSON"} })
    mut object = $ref.object
    mut depth = 0
    while $object.type == "tag" {
        $depth = $depth + 1
        if $depth > 8 { error make {msg: $"tag ($tag) nests more than 8 tag objects"} }
        $object = (gh-json $"repos/($repo)/git/tags/($object.sha)").object
    }
    if $object.type != "commit" { error make {msg: $"tag ($tag) points at a ($object.type), not a commit"} }
    $object.sha
}

def assets-of [repo: string, release: int]: nothing -> list<record<name: string, digest: string, state: string>> {
    (gh-json $"repos/($repo)/releases/($release)/assets") | each {|asset|
        {name: $asset.name, digest: ($asset.digest? | default ""), state: ($asset.state? | default "")}
    }
}

# Upload the raw file to the release's own upload endpoint, as the API requires.
def upload [upload_url: string, file: path]: nothing -> any {
    let name = ($file | path basename)
    let url = ($upload_url | str replace --regex '\{\?name,label\}' '' | str replace --regex '\{.*\}$' '')
    let out = (do { ^gh api --method POST --hostname uploads.github.com -H "Content-Type: application/octet-stream" -H "Accept: application/vnd.github+json" $"($url)?name=($name)" --input $file } | complete)
    if $out.exit_code == 0 { return 0 }
    let stderr = ($out.stderr | str trim)
    if ($stderr | str contains "already_exists") or ($stderr | str contains "HTTP 422") { return 422 }
    error make {msg: $"uploading ($name) failed: ($stderr)"}
}

# Download the published asset and prove the public URL serves these bytes.
def verify_public [url: string, sha: string] {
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
}

# `digest  filename`, the one format `sha256sum -c` accepts.
export def sidecar [name: string, sha: string]: nothing -> string {
    $"($sha)  ($name)\n"
}

def main [
    --tag: string              # the dedicated native tag, e.g. blood-native-v1
    --archive: path            # the tested .tar.gz
    --source-sha: string       # the commit the archive was built from; must be the tag's commit
    --execute                  # perform the GitHub writes; without it, print the plan only
    --repo: string = ""        # owner/repo, defaults to GITHUB_REPOSITORY
    --public-url: string = ""  # override for the final download check (tests use file://)
] {
    let repo = if $repo == "" { $env.GITHUB_REPOSITORY? | default "" } else { $repo }
    if $repo == "" { error make {msg: "pass --repo or set GITHUB_REPOSITORY"} }
    if $tag == "" { error make {msg: "pass --tag with a dedicated native tag"} }
    if $archive == null { error make {msg: "pass --archive with the built .tar.gz"} }
    if ($source_sha | default "") == "" { error make {msg: "pass --source-sha: the archive must be tied to the tag's commit"} }
    let archive = ($archive | path expand)
    if not ($archive | path exists) { error make {msg: $"archive not found: ($archive)"} }
    if not (($archive | path basename) == $ASSET) {
        error make {msg: $"asset must be named ($ASSET) because package.blood pins that name"}
    }
    let sha = (sha256sum $archive | split row " " | first)
    let checksum_file = ($archive | str replace --regex '\.tar\.gz$' '.tar.gz.sha256')

    # Bind the bytes to the tag before anything is written.
    let commit = (tag_commit $repo $tag)
    if $commit != $source_sha {
        print $"refusing to publish: ($tag) points at ($commit), not ($source_sha); publish the archive from the tagged commit"
        error make {msg: "native publication refused; see the line above"}
    }

    let release = (pick_release $tag (gh-json $"repos/($repo)/releases?per_page=100"))
    let existing = if $release == null { [] } else { assets-of $repo $release.id }
    # The builder writes the sidecar; a missing one is generated only when writing, so a dry run
    # leaves the checkout untouched. Its format must be what `sha256sum -c` accepts.
    let expected_sidecar = (sidecar $ASSET $sha)
    mut sidecar_ready = false
    if ($checksum_file | path exists) {
        if (open --raw $checksum_file) == $expected_sidecar {
            $sidecar_ready = true
        } else if $execute {
            print $"note: rewriting ($checksum_file | path basename) into the digest-first format"
            $expected_sidecar | save --force $checksum_file
            $sidecar_ready = true
        } else {
            # A dry run must leave the checkout untouched, even when the sidecar is wrong.
            print $"plan: would rewrite ($checksum_file | path basename) into the digest-first format"
        }
    } else if $execute {
        $expected_sidecar | save --force $checksum_file
        $sidecar_ready = true
    } else {
        print $"plan: would generate ($checksum_file | path basename)"
    }
    let publishable = if $sidecar_ready { [$archive $checksum_file] } else { [$archive] }

    mut pending = []
    for file in $publishable {
        let name = ($file | path basename)
        let digest = (sha256sum $file | split row " " | first)
        let planned = (plan_asset $name $digest $existing)
        print $"plan: ($planned.action) — ($planned.reason)"
        if $planned.action == "error" { error make {msg: $planned.reason} }
        if $planned.action == "upload" { $pending = ($pending | append {file: $file, sha: $digest}) }
    }
    if $release != null and not $release.draft and ($pending | is-empty) {
        print $"($tag) is already published with these exact bytes; nothing to upload"
        if $execute {
            # A previous run may have published the draft and then failed this download check, so the
            # no-write path must still prove the public URL.
            let url = if $public_url == "" { $"https://github.com/($repo)/releases/download/($tag)/($ASSET)" } else { $public_url }
            verify_public $url $sha
            print $"✅ ($tag) serves ($sha) at ($url)"
        }
        return
    }

    if not $execute {
        print $"dry run: would publish ($ASSET) ($sha) to ($tag) in ($repo)"
        print "re-run with --execute to perform the writes; no delete or clobber path exists"
        return
    }

    let current = if $release == null { null } else { $release }
    let release_id = if $current == null {
        let created = (do { ^gh api --method POST $"repos/($repo)/releases" -f $"tag_name=($tag)" -f $"name=($tag)" -F draft=true -f $"body=Prebuilt Blood facade archive. Source commit: ($source_sha)" } | complete)
        if $created.exit_code != 0 {
            error make {msg: $"creating the draft release failed: ($created.stderr | str trim)"}
        }
        (($created.stdout | from json).id)
    } else {
        $current.id
    }
    # Resume an existing draft by its upload URL rather than creating a second draft.
    let info = (gh-json $"repos/($repo)/releases/($release_id)")
    let upload_url = ($info.upload_url | default "")
    if $upload_url == "" { error make {msg: "the release has no upload_url; refusing to guess an endpoint"} }

    for item in $pending {
        let name = ($item.file | path basename)
        let before = (assets-of $repo $release_id)
        let planned = (plan_asset $name $item.sha $before)
        if $planned.action == "error" { error make {msg: $planned.reason} }
        if $planned.action == "skip" { print $"kept: ($planned.reason)"; continue }
        let code = (upload $upload_url $item.file)
        if $code == 422 {
            # Lost a race with a concurrent publish: accept only the same bytes.
            let after = (assets-of $repo $release_id)
            let retry = (plan_asset $name $item.sha $after)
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
    for file in $publishable {
        let name = ($file | path basename)
        let digest = (sha256sum $file | split row " " | first)
        let planned = (plan_asset $name $digest $verified)
        if $planned.action != "skip" {
            error make {msg: $"($name) did not verify after upload: ($planned.reason)"}
        }
    }
    print "both assets verify on the release"

    if $info.draft {
        let published = (do { ^gh api --method PATCH $"repos/($repo)/releases/($release_id)" -F draft=false } | complete)
        if $published.exit_code != 0 {
            error make {msg: $"publishing the draft failed: ($published.stderr | str trim)"}
        }
        print "draft published"
    }

    let url = if $public_url == "" { $"https://github.com/($repo)/releases/download/($tag)/($ASSET)" } else { $public_url }
    verify_public $url $sha
    print $"✅ ($tag) serves ($sha) at ($url)"
    print "next: nu scripts/ci/blood_native_archive.nu --enable --url <the URL above>"
}
