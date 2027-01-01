#!/usr/bin/env nu
# Strict Linux x86-64 gate for the experimental Blood source package.
# Usage: nu scripts/ci/blood_gate.nu /path/to/clean/uniffi-bindgen-blood-checkout
# This script never downloads a toolchain or changes the generator checkout.

export const GENERATOR_REV = "4f6922aa6f6d74845334666ec45d5e20a2afb544"
export const BLOOD_VERSION = "blood 0.0.30 ("

def run-checked [cmd: string, ...args: string] {
    run-external $cmd ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

export def verify_generator [source: path] {
    let source = ($source | path expand)
    let root = (do { ^git -C $source rev-parse --show-toplevel } | complete)
    if $root.exit_code != 0 or (($root.stdout | str trim | path expand) != $source) {
        error make {msg: "generator source must be the root of a Git checkout"}
    }
    let revision = (do { ^git -C $source rev-parse HEAD } | complete)
    if $revision.exit_code != 0 or ($revision.stdout | str trim) != $GENERATOR_REV {
        error make {msg: $"generator checkout must be at pinned revision ($GENERATOR_REV)"}
    }
    let status = (do { ^git -C $source status --porcelain --untracked-files=all } | complete)
    if $status.exit_code != 0 or ($status.stdout | str trim | is-not-empty) {
        error make {msg: "generator checkout must have no tracked or untracked changes"}
    }
}

export def verify_blood_version [actual: string] {
    if not ($actual | str starts-with $BLOOD_VERSION) {
        error make {msg: $"Blood 0.0.30 required; got ($actual)"}
    }
}

def main [generator_source: path] {
    if $nu.os-info.name != "linux" or $nu.os-info.arch != "x86_64" {
        error make {msg: "the strict Blood gate currently supports Linux x86-64 only"}
    }
    let root = ($env.FILE_PWD | path join .. .. | path expand)
    let source = ($generator_source | path expand)
    verify_generator $source
    if (which blood | is-empty) { error make {msg: "Blood 0.0.30 must be on PATH"} }
    let version = (do { ^blood --version } | complete)
    if $version.exit_code != 0 { error make {msg: "could not run blood --version"} }
    verify_blood_version ($version.stdout | str trim)
    print $"Blood: ($version.stdout | str trim); generator source: ($GENERATOR_REV)"
    let target = ($root | path join target blood-bindgen)
    with-env {CARGO_TARGET_DIR: $target} {
        run-checked cargo -- build --locked --manifest-path ($source | path join Cargo.toml) --package uniffi-bindgen-blood --bin uniffi-bindgen-blood
    }
    let generator = ($target | path join debug uniffi-bindgen-blood)
    cd $root
    run-checked nu -- scripts/test_blood_facade.nu $generator
    # Includes byte-for-byte regeneration comparison, FFI-permission denial,
    # Path and pinned local-Git consumer linking/real-socket execution.
    run-checked nu -- scripts/test_blood_consumer.nu $generator
    # Native Blood-owned sockets, actual process death and durable reopen.
    run-checked nu -- scripts/test_blood_durable_restart.nu $generator
    print "Blood gate passed (Linux x86-64; no public-fetch or indexer claim)."
}
