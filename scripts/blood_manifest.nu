#!/usr/bin/env nu
# `packages/blood/stem_mqtt/package.blood` is what a released consumer fetches. Two shapes exist:
#
#   released — links the prebuilt static archive pinned by `Ffi.archives` (Linux x86-64 only)
#   vendored — links `vendor/libmqtt_blood_facade.so` beside the package, for local staging and for
#              targets the archive does not cover
#
# Rollout stage 1 keeps the *vendored* shape committed, because the archive's release URL does not
# exist yet: a `Ffi.archives` entry would make every Git install fail at link time. Stage 2 flips it
# once `blood-native-v1` is published (see docs/blood-bindings-status.md). Deriving both shapes here
# keeps the drift check honest in either stage.
use std/assert

const ARCHIVE_LINE = '^\s*archives: \[.*\]$'
const LIBS_LINE = '^\s*libs: \[(.*)\]$'
const LIB_DIRS_LINE = '^\s*lib_dirs: \[.*\]$'
# `archives` is a field of `Ffi`, not of `Link`, so the entry goes beside `symbols`.
const SYMBOLS_LINE = '^\s*symbols: \[.*\]$'

# The manifest rewritten to link `vendor/libmqtt_blood_facade.so` instead of a published archive.
export def vendor_manifest [text: string]: nothing -> string {
    let without_archive = ($text | lines | where {|line| not ($line =~ $ARCHIVE_LINE)})
    let has_lib_dirs = ($without_archive | any {|line| $line =~ $LIB_DIRS_LINE})
    let staged = ($without_archive | each {|line|
        if (not $has_lib_dirs) and ($line =~ $LIBS_LINE) {
            [$line ($line | str replace --regex 'libs: \[.*\]' 'lib_dirs: ["vendor"]')]
        } else {
            [$line]
        }
    } | flatten | str join (char nl))
    if ($staged | str contains 'archives:') {
        error make {msg: "vendored manifest still downloads a native archive"}
    }
    $staged
}

# The manifest in its released shape: the given archive entry, no `vendor` link directory.
export def archive_manifest [text: string, url: string, sha256: string]: nothing -> string {
    assert equal ($sha256 | str length) 64
    let entry = $"        archives: [Archive { target: \"linux-x64\", url: \"($url)\", sha256: \"($sha256)\" }]"
    let base = ($text | lines | where {|line| not ($line =~ $ARCHIVE_LINE) and not ($line =~ $LIB_DIRS_LINE)})
    let inserted = ($base | each {|line|
        if $line =~ $SYMBOLS_LINE { [$line $entry] } else { [$line] }
    } | flatten | str join (char nl))
    $inserted
}

# Decide what a version bump or a re-pin may do with the archive entry.
#
# Write-once rule: a URL that consumers can pin must keep serving the same bytes, so a changed
# archive needs a *new* URL, published before the manifest points at it. `--update` therefore
# refuses to swap the digest under an unchanged URL.
#
#   no pin                     -> "none"   (stage 1: a version bump leaves the manifest alone)
#   same bytes                 -> "none"
#   new bytes, no URL          -> "error"
#   new bytes, the pinned URL  -> "error"  (same URL must keep serving the same bytes)
#   new bytes, a new URL       -> "repin"
#   a new URL for the same bytes -> "none" (nothing to change)
export def plan_pin_update [text: string, built_sha: string, url: string = ""]: nothing -> any {
    assert equal ($built_sha | str length) 64
    # An omitted `--url` arrives as `nothing`, which must mean "no new URL".
    let url = ($url | default "" | into string)
    let pin = (pin_of $text)
    if $pin == null {
        return {action: "none", reason: "stage 1: no archive is pinned yet, so a version bump leaves the manifest alone"}
    }
    if $pin.sha == $built_sha {
        return {action: "none", reason: "the pinned archive already matches this build"}
    }
    if $url == "" {
        return {action: "error", reason: $"the archive bytes changed but the pinned URL is unchanged
pinned:  ($pin.url)
sha256:  ($pin.sha)
rebuilt: ($built_sha)
fix: publish the new archive at a new write-once URL, then pass --url with that URL"}
    }
    if $url == $pin.url {
        return {action: "error", reason: $"($url) already serves the pinned archive; a write-once URL cannot change bytes — publish a new URL instead"}
    }
    {action: "repin", reason: "new bytes at a new URL", url: $url}
}

# The archive entry of a manifest, or null in stage 1.
export def pin_of [text: string]: nothing -> any {
    let sha = ($text | parse --regex 'sha256:\s*"(?<sha>[0-9a-f]{64})"' | get -o 0.sha)
    let url = ($text | parse --regex 'url:\s*"(?<url>[^"]+)"' | get -o 0.url)
    if $sha == null and $url == null { return null }
    if $sha == null or $url == null {
        error make {msg: "the archives entry needs both a url and a sha256"}
    }
    {sha: $sha, url: $url}
}

# Rewrite the entry to the given URL and digest (callers decide the policy first).
export def pin_entry [text: string, url: string, sha256: string]: nothing -> string {
    let updated = ($text
        | str replace --regex 'url:\s*"[^"]+"' $"url: \"($url)\""
        | str replace --regex 'sha256:\s*"[0-9a-f]{64}"' $"sha256: \"($sha256)\"")
    if $updated == $text { error make {msg: "could not rewrite the archives entry"} }
    $updated
}
