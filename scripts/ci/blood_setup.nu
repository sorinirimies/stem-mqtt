#!/usr/bin/env nu
# Install only the pinned Linux x86-64 Blood fixture toolchain into a new path.
# CI runs this explicitly; regular local development never downloads it.
export const BLOOD_URL = "https://github.com/anomalyco/blood/releases/download/v0.0.29/blood-0.0.29-linux-x86_64.tar.gz"
export const BLOOD_SHA256 = "9b79537d6096747979ea1d63d92a14aacd4a041ab8e1b4c6e8e74329ab421083"

export def verify_digest [actual: string] {
    if $actual != $BLOOD_SHA256 { error make {msg: $"Blood archive SHA-256 mismatch: expected ($BLOOD_SHA256), got ($actual)"} }
}

export def verify_archive [archive: path] {
    verify_digest (open --raw $archive | hash sha256)
}

def run-checked [cmd: string, ...args: string] {
    run-external $cmd ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

def main [output: path, --archive: path] {
    if $nu.os-info.name != "linux" or $nu.os-info.arch != "x86_64" {
        error make {msg: "Blood fixture toolchain is pinned only for Linux x86-64"}
    }
    let output = ($output | path expand)
    if ($output | path exists) { error make {msg: $"refusing to overwrite ($output)"} }
    let scratch = (^mktemp -d | str trim)
    if $env.LAST_EXIT_CODE != 0 or ($scratch | is-empty) { error make {msg: "could not create scratch directory"} }
    try {
        let input = if $archive == null {
            let downloaded = ($scratch | path join blood.tar.gz)
            run-checked curl -- --fail --location --retry 5 --retry-all-errors --output $downloaded $BLOOD_URL
            $downloaded
        } else { $archive | path expand }
        verify_archive $input
        let extracted = ($scratch | path join compiler)
        mkdir $extracted
        run-checked tar -- -xzf $input -C $extracted
        let version = (do { ^($extracted | path join blood) --version } | complete)
        if $version.exit_code != 0 or not (($version.stdout | str trim) | str starts-with "blood 0.0.29 (") {
            error make {msg: "verified Blood archive did not report version 0.0.29"}
        }
        mv $extracted $output
        print $"Installed ($version.stdout | str trim) at ($output)"
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}
