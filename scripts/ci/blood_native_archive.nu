#!/usr/bin/env nu
# Build the prebuilt static native archive that packages/blood/stem_mqtt/package.blood fetches.
#
# Blood downloads `Ffi.archives` entries itself, verifies the SHA-256 and puts `lib/` on the link
# line, so a consumer only needs `blood pkg add ... --allow-ffi`: no shared-library path, no
# `LD_LIBRARY_PATH`, no linker flags. The archive is a *static* library because Blood links it into
# the test/program binary; a shared object would still need a runtime search path on Linux (Blood
# refuses `$ORIGIN` runpaths).
#
# The bytes depend on the archiver as well as on rustc: a host `ar` 2.47 and the pinned image's
# GNU ar 2.40 produce different archives from identical sources. So the build runs inside the
# digest-pinned image below, which fixes rustc, ar, tar and gzip together; the committed SHA-256 is
# only meaningful for that image. `--host` exists for a quick local build and is not authoritative.
#
# Usage:
#   nu scripts/ci/blood_native_archive.nu --release              # build into target/blood-native/
#   nu scripts/ci/blood_native_archive.nu --check                # rebuild and compare the committed pin
#   nu scripts/ci/blood_native_archive.nu --check --require-pin  # refuse when the manifest has no pin
#   nu scripts/ci/blood_native_archive.nu --enable               # add the archives entry (rollout stage 2)
#   nu scripts/ci/blood_native_archive.nu --update               # refresh an existing pin's SHA-256
#   nu scripts/ci/blood_native_archive.nu --print-archive-name   # the asset file name
use std/assert
use ../blood_manifest.nu [plan_pin_update pin_entry pin_of]

const ASSET = "libmqtt_blood_facade-linux-x64.tar.gz"
const MANIFEST = "packages/blood/stem_mqtt/package.blood"
# Immutable release that carries the archive. Its URL never moves, so a package release never
# depends on an asset that is uploaded after the tag exists.
const NATIVE_TAG = "blood-native-v1"
# `rust:1.90.0-bookworm` for linux/amd64. Pinning the digest pins rustc, GNU ar, tar and gzip.
const IMAGE = "rust:1.90.0-bookworm@sha256:3f6e6f8d8725a65a2db964bb828850f888d430c68784d661f753144e5d787207"

def run-checked [cmd: string, ...args: string] {
    # `--` keeps `run-external` from reading the callee's own `--flag` arguments as its own.
    run-external $cmd -- ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

# Build the archive; returns the path and digest. Container by default, `--host` for local checks.
export def build [--release, --host, --out-dir: path]: nothing -> record<path: path, sha: string> {
    let root = ($env.FILE_PWD | path dirname | path dirname)
    cd $root
    let out = ($out_dir | default ($root | path join target blood-native) | path expand)
    mkdir $out
    let profile = if $release { "--release" } else { "--dev" }
    if $host {
        print $"note: a host build is not authoritative — the pinned SHA-256 comes from ($IMAGE)"
        run-checked sh -- ($root | path join scripts ci blood_native_archive.sh) $profile --out-dir $out
    } else {
        let runtime = if (which docker | is-not-empty) { "docker" } else if (which podman | is-not-empty) { "podman" } else { "" }
        if $runtime == "" {
            error make {msg: "no docker or podman; install one, or pass --host knowing the bytes are not authoritative"}
        }
        # Mount the repository at a fixed path so the recorded paths cannot leak in, and keep the
        # registry cache between runs. No `--network` override: `--locked` fixes the crate set.
        # An output directory outside the repository needs its own mount.
        let inside = (($out | str starts-with $"($root)/"))
        let target = if $inside { $"/w/($out | path relative-to $root)" } else { "/out" }
        let extra = if $inside { [] } else { [--volume $"($out):/out"] }
        run-checked $runtime -- run --rm --volume $"($root):/w" --volume "stem-mqtt-cargo:/root/.cargo" ...$extra --workdir /w --env $"CARGO_TARGET_DIR=($target)" $IMAGE sh /w/scripts/ci/blood_native_archive.sh $profile --out-dir $target
    }
    let archive = ($out | path join $ASSET)
    if not ($archive | path exists) { error make {msg: $"archive not produced: ($archive)"} }
    let sha = (sha256sum $archive | split row " " | first)
    {path: $archive, sha: $sha}
}

def native_url []: nothing -> string {
    $"https://github.com/sorinirimies/stem-mqtt/releases/download/($NATIVE_TAG)/($ASSET)"
}

def entry [sha: string, url: string]: nothing -> string {
    $"        archives: [Archive { target: \"linux-x64\", url: \"($url)\", sha256: \"($sha)\" }]"
}

# The manifest may only point at bytes that are already published, and only at the bytes we built.
def require_live [url: string, sha: string] {
    if not ($url | str starts-with 'https://') { error make {msg: $"($url) is not an https URL"} }
    let scratch = (^mktemp -d | str trim)
    let downloaded = ($scratch | path join "archive.tar.gz")
    let fetched = (do { ^curl --silent --show-error --fail --location $url --output $downloaded } | complete)
    if $fetched.exit_code != 0 {
        rm -rf $scratch
        error make {msg: $"($url) is not published yet: ($fetched.stderr | str trim)"}
    }
    let live = (sha256sum $downloaded | split row " " | first)
    rm -rf $scratch
    if $live != $sha {
        error make {msg: $"($url) serves ($live), not the archive built here ($sha); publish these bytes there first"}
    }
}

def main [
    --release           # build the release profile (the published archive)
    --check             # rebuild and compare with the committed pin
    --require-pin       # fail when the manifest has no archive entry (release gating after rollout)
    --enable            # add the archives entry pinned to the native release (rollout stage 2)
    --update            # re-pin an existing entry (refuses to change bytes under one URL)
    --url: string = ""  # new write-once archive URL for --enable/--update
    --host              # build on this host instead of the pinned image (not authoritative)
    --out-dir: path
    --print-archive-name
] {
    let root = ($env.FILE_PWD | path dirname | path dirname)
    if $print_archive_name { print $ASSET; return }
    let manifest_path = ($root | path join $MANIFEST)
    let text = (open $manifest_path --raw)
    let pin = (pin_of $text)

    if ($enable or $update) and ($check or $require_pin or $print_archive_name) {
        error make {msg: "--enable/--update rewrite the manifest; run the check separately"}
    }
    if $enable and $pin != null { error make {msg: $"($MANIFEST) already pins an archive; use --update"} }
    if $url != "" and not ($enable or $update) {
        error make {msg: "--url only applies to --enable or --update"}
    }

    if $require_pin and $pin == null {
        error make {msg: $"($MANIFEST) pins no native archive yet
The one-step install needs the archive published under the ($NATIVE_TAG) release first:
  1. nu scripts/ci/blood_native_archive.nu --release
  2. gh release create ($NATIVE_TAG) --title ... --notes ... target/blood-native/($ASSET) target/blood-native/($ASSET).sha256
  3. nu scripts/ci/blood_native_archive.nu --enable   # then commit the manifest change"}
    }

    # The pin is the release archive, so every comparison uses the release profile.
    let releasing = ($release or $check or $enable or $update)
    let built = (build --release=$releasing --host=$host --out-dir $out_dir)
    print $"archive: ($built.path)"
    print $"sha256:  ($built.sha)"

    if $enable {
        let target = if $url == "" { native_url } else { $url }
        require_live $target $built.sha
        # `archives` belongs to `Ffi`, so it goes right after `symbols`; `vendor` goes away
        # because the archive supplies the library.
        let updated = ($text
            | str replace --regex '(?m)^(\s*symbols: \[.*\])\s*\n' $"$1\n(entry $built.sha $target)\n"
            | str replace --regex '(?m)^\s*lib_dirs: \[.*\]\s*\n' '')
        if $updated == $text { error make {msg: $"could not rewrite ($MANIFEST)"} }
        $updated | save --force $manifest_path
        print $"✅ ($MANIFEST) now pins ($target) archive ($built.sha)"
        return
    }
    if $update {
        let plan = (plan_pin_update $text $built.sha $url)
        if $plan.action == "error" { error make {msg: $plan.reason} }
        if $plan.action == "none" {
            print $"ℹ️  nothing to re-pin: ($plan.reason)"
            return
        }
        let target = $plan.url
        require_live $target $built.sha
        (pin_entry $text $target $built.sha) | save --force $manifest_path
        print $"✅ ($MANIFEST) re-pinned to ($target) ($built.sha)"
        return
    }

    if $check {
        if $pin == null {
            print $"ℹ️  no native archive pinned yet — rollout stage 1; built ($built.sha)"
        } else if $pin.sha != $built.sha {
            error make {msg: $"($MANIFEST) pins stale native archive bytes
committed: ($pin.sha)
rebuilt:   ($built.sha)
fix: run `nu scripts/ci/blood_native_archive.nu --update` and commit the result"}
        } else {
            print $"✅ native archive pin is current: ($pin.sha)"
        }
        return
    }
    if $release {
        print $"next: publish ($ASSET | path basename) and its .sha256 under the ($NATIVE_TAG) release, then run --enable"
        print $"url:  https://github.com/sorinirimies/stem-mqtt/releases/download/($NATIVE_TAG)/($ASSET)"
    }
}
