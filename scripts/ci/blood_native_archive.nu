#!/usr/bin/env nu
# Build the prebuilt static native archive that packages/blood/stem_mqtt/package.blood fetches.
#
# Blood downloads `Ffi.archives` entries itself, verifies the SHA-256 and puts `lib/` on the link
# line, so a consumer only needs `blood pkg add ... --allow-ffi`: no shared-library path, no
# `LD_LIBRARY_PATH`, no linker flags. The archive is a *static* library because Blood links it into
# the test/program binary; a shared object would still need a runtime search path on Linux.
#
# The archive must be reproducible: the committed SHA-256 is the only pin, and CI rebuilds it to
# verify. `--release` builds for the release asset; `--check` refuses when the manifest pin is stale.
# Usage:
#   nu scripts/ci/blood_native_archive.nu --release            # build into target/blood-native/
#   nu scripts/ci/blood_native_archive.nu --check              # build and compare the committed pin
#   nu scripts/ci/blood_native_archive.nu --check --require-tag # also require the URL tag to be the version
#   nu scripts/ci/blood_native_archive.nu --update             # rewrite the manifest URL tag and SHA-256
#   nu scripts/ci/blood_native_archive.nu --print-archive-name # the asset file name
use std/assert

const TARGET = "linux-x64"
const LIB = "libmqtt_blood_facade.a"
const ASSET = "libmqtt_blood_facade-linux-x64.tar.gz"
const MANIFEST = "packages/blood/stem_mqtt/package.blood"
# Pinned so a maintainer machine and CI produce byte-identical object files.
const TOOLCHAIN = "1.90.0"

def run-checked [cmd: string, ...args: string] {
    run-external $cmd ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

# The committed SHA-256 and URL tag for the archive.
export def manifest_pin [text: string]: nothing -> record<sha: string, tag: string> {
    let sha = ($text | parse --regex 'sha256:\s*"(?<sha>[0-9a-f]{64})"' | get -o 0.sha)
    let tag = ($text | parse --regex 'releases/download/(?<tag>[^/"]+)/libmqtt_blood_facade-linux-x64\.tar\.gz' | get -o 0.tag)
    if $sha == null or $tag == null {
        error make {msg: $"($MANIFEST) has no archives entry with a pinned SHA-256 and URL tag"}
    }
    {sha: $sha, tag: $tag}
}

# Build the static library and package it deterministically; returns the archive path and digest.
export def build [--release, --out-dir: path]: nothing -> record<path: path, sha: string> {
    if $nu.os-info.name != "linux" or $nu.os-info.arch != "x86_64" {
        error make {msg: $"the prebuilt archive is built on Linux x86-64 only, not ($nu.os-info.name)/($nu.os-info.arch)"}
    }
    let root = ($env.FILE_PWD | path dirname | path dirname)
    cd $root
    let target = $env.CARGO_TARGET_DIR? | default ($root | path join target) | path expand
    let profile = if $release { "release" } else { "debug" }
    # Debug info records absolute paths, so it must be dropped for the bytes to be reproducible.
    with-env {CARGO_TARGET_DIR: $target, CARGO_PROFILE_RELEASE_STRIP: "debuginfo", CARGO_PROFILE_DEV_STRIP: "debuginfo"} {
        if $release {
            run-checked cargo -- $"+($TOOLCHAIN)" rustc --locked --release -p stem-mqtt-blood-facade --lib --crate-type staticlib
        } else {
            run-checked cargo -- $"+($TOOLCHAIN)" rustc --locked -p stem-mqtt-blood-facade --lib --crate-type staticlib
        }
    }
    let lib = ($target | path join $profile $LIB)
    if not ($lib | path exists) { error make {msg: $"static library not found: ($lib)"} }
    let out = $out_dir | default ($target | path join blood-native) | path expand
    let stage = ($out | path join "stage")
    rm -rf $stage
    mkdir ($stage | path join lib)
    cp $lib ($stage | path join lib $LIB)
    let archive = ($out | path join $ASSET)
    # Fixed member order, ownership and mtime; gzip without the name/time header.
    let tar_file = ($out | path join "payload.tar")
    run-checked tar -- --create --file $tar_file --directory $stage --sort=name --owner=0 --group=0 --numeric-owner --mtime=@0 lib
    run-checked bash -- -c $"gzip -9 -n -c '($tar_file)' > '($archive)'"
    rm -f $tar_file
    rm -rf $stage
    let sha = (sha256sum $archive | split row " " | first)
    {path: $archive, sha: $sha}
}

def main [--release, --check, --require-tag, --update, --out-dir: path, --print-archive-name] {
    let root = ($env.FILE_PWD | path dirname | path dirname)
    if $print_archive_name { print $ASSET; return }
    if $update { update_manifest --out-dir $out_dir; return }
    let pin = manifest_pin (open ($root | path join $MANIFEST) --raw)
    # The URL tag names the release that ships the archive, so it only has to match once the version
    # bump lands. `--require-tag` is the release-time check; `--check` guards the committed bytes.
    let version = (open ($root | path join Cargo.toml) | get workspace.package.version)
    if $require_tag and ($pin.tag | str replace --regex '^v' '') != $version {
        error make {msg: $"($MANIFEST) pins the archive on ($pin.tag) but the workspace version is ($version)
fix: run `nu scripts/ci/blood_native_archive.nu --update` before tagging"}
    }
    let built = (build --release --out-dir $out_dir)
    print $"archive: ($built.path)"
    print $"sha256:  ($built.sha)"
    let expected = ($built.path | path dirname | path join $"($built.path | path basename).sha256")
    $"($built.sha)  ($built.path | path basename)\n" | save --force $expected
    if $check {
        if $built.sha != $pin.sha {
            error make {msg: $"($MANIFEST) pins stale native archive bytes
committed: ($pin.sha)
rebuilt:   ($built.sha)
fix: run `nu scripts/ci/blood_native_archive.nu --update` and commit the result"}
        }
        print $"✅ native archive pin is current: ($pin.sha)"
    }
    if ($release and not $check) {
        print $"upload ($built.path | path basename) to the ($pin.tag) release asset"
        print $"url: https://github.com/sorinirimies/stem-mqtt/releases/download/($pin.tag)/($built.path | path basename)"
    }
}

# Rewrite the manifest's archive URL tag and SHA-256 for the current workspace version.
export def update_manifest [--out-dir: path] {
    let root = ($env.FILE_PWD | path dirname | path dirname)
    let version = (open ($root | path join Cargo.toml) | get workspace.package.version)
    let built = (build --release --out-dir $out_dir)
    let path = ($root | path join $MANIFEST)
    let text = (open $path --raw)
    let updated = ($text
        | str replace --regex 'releases/download/[^/"]+/libmqtt_blood_facade-linux-x64\.tar\.gz' $"releases/download/v($version)/libmqtt_blood_facade-linux-x64.tar.gz"
        | str replace --regex 'sha256:\s*"[0-9a-f]{64}"' $"sha256: \"($built.sha)\"")
    if $updated == $text { error make {msg: $"could not rewrite ($MANIFEST)"} }
    $updated | save --force $path
    print $"✅ ($MANIFEST) pins the v($version) archive ($built.sha)"
}
