#!/usr/bin/env nu
# Verify that a *published* release installs and runs as a plain Blood dependency.
#
# The point is the absence of setup: the consumer shell has no `LD_LIBRARY_PATH`, `LIBRARY_PATH`,
# `LD_RUN_PATH`, `BLOOD_DIRECT_LD` or `BLOOD_CC`, and no local copy of `libmqtt_blood_facade.so`.
# Blood downloads the archive pinned in `package.blood`, verifies its SHA-256 and links it into the
# test binary, so a missing or mismatched asset fails here rather than for the first user.
#
# Usage: nu scripts/test_blood_plugin.nu --tag v0.11.1
# Requires network access and Blood 0.0.30 on PATH. `--repo` and `--ca-cert` exist for a local
# mirror and for the harness that serves the archive from a throwaway HTTPS server.
def run-checked [cmd: string, ...args: string] {
    run-external $cmd ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

def main [
    --tag: string = "v0.11.1"       # release tag that carries the package and the archive
    --repo: string = "github:sorinirimies/stem-mqtt"  # package source, e.g. a local bare repository
    --ca-cert: path                 # extra CA bundle for the archive download
    --expected: int = 5             # real-socket cases the published consumer suite runs
] {
    let root = ($env.FILE_PWD | path dirname)
    if (which blood | is-empty) { error make {msg: "Blood is not on PATH"} }
    let version = (do { blood --version } | str trim)
    if not ($version | str contains "0.0.30") {
        error make {msg: $"this check is written for Blood 0.0.30, found: ($version)"}
    }
    let scratch = (^mktemp -d | str trim)
    if $env.LAST_EXIT_CODE != 0 or ($scratch | is-empty) { error make {msg: "could not create scratch directory"} }
    try {
        # A clean environment: only what a user would have. `hide-env` matters as much as the
        # overlay — an inherited `LD_LIBRARY_PATH` or `BLOOD_CC` would mask a missing archive, and a
        # warm package cache would hide a download that never happened.
        let cache = ($scratch | path join "blood-cache")
        mkdir $cache
        let clean = {PATH: $env.PATH, HOME: $env.HOME, TMPDIR: ($env.TMPDIR? | default "/tmp"), BLOOD_PKG_CACHE: $cache}
            | merge (if $ca_cert == null { {} } else { {CURL_CA_BUNDLE: ($ca_cert | path expand)} })
        with-env $clean {
            hide-env -i LD_LIBRARY_PATH LIBRARY_PATH LD_RUN_PATH BLOOD_DIRECT_LD BLOOD_CC BLOOD_TEST_VM BLOOD_OFFLINE
            cd $scratch
            run-checked blood -- new app
            cd ($scratch | path join app)
            if ($repo | str starts-with 'github:') {
                run-checked blood -- pkg add $"($repo)@($tag)" --path packages/blood/stem_mqtt --name stem_mqtt --allow-ffi
            } else {
                # A full Git URL needs the ref flag; `owner/repo@ref` is GitHub shorthand only.
                run-checked blood -- pkg add $repo --path packages/blood/stem_mqtt --name stem_mqtt --tag $tag --allow-ffi
            }
            cp ($root | path join tests bindings blood consumer lib_tests.blood) ($scratch | path join app lib_tests.blood)
            run-checked blood -- check
            let result = (do { ^blood test } | complete)
            print $result.stdout
            print -e $result.stderr
            if $result.exit_code != 0 { error make {msg: $"published package tests failed with exit ($result.exit_code)"} }
            let summary = (($result.stdout) | lines | where {|l| $l | str contains 'executed='} | last)
            if $summary == null { error make {msg: "no Blood test summary in the published package run"} }
            let executed = ($summary | parse --regex 'executed=(?<n>\d+)' | get n | last | into int)
            let failed = ($summary | parse --regex 'failed=(?<n>\d+)' | get n | last | into int)
            if $failed != 0 { error make {msg: $"published package reported ($failed) failed cases: ($summary)"} }
            if $executed != $expected { error make {msg: $"expected ($expected) executed cases, got ($executed): ($summary)"} }
            # The cache was empty, so the native archive must have been fetched and unpacked here.
            let native = (glob $"($cache)/native/*")
            if ($native | is-empty) {
                error make {msg: $"no native archive was downloaded into the empty cache ($cache); the link did not use Ffi.archives"}
            }
            print $"✅ ($tag) installs with `blood pkg add` and runs ($executed) real-socket tests without any native-library setup"
        }
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}
