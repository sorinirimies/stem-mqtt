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
