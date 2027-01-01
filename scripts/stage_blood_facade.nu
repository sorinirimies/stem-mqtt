#!/usr/bin/env nu
# Stage an *experimental* local Blood provider; this does not publish it.
# Usage: nu scripts/stage_blood_facade.nu /path/to/uniffi-bindgen-blood /new/output/directory [--release]

def run-checked [cmd: string, ...args: string] {
    run-external $cmd ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

def main [generator: path, output: path, --release] {
    if $nu.os-info.name != "linux" or $nu.os-info.arch != "x86_64" {
        error make {msg: "experimental Blood provider staging is only set up for Linux x86-64"}
    }
    let root = ($env.FILE_PWD | path dirname)
    let generator = ($generator | path expand)
    let output = ($output | path expand)
    if not ($generator | path exists) { error make {msg: $"generator not found: ($generator)"} }
    if ($output | path exists) { error make {msg: $"refusing to overwrite existing output: ($output)"} }
    cd $root
    run-checked $generator -- --version
    let profile = if $release { "release" } else { "debug" }
    with-env {CARGO_TARGET_DIR: ($root | path join target), CARGO_PROFILE_DEV_STRIP: "none", CARGO_PROFILE_RELEASE_STRIP: "none"} {
        if $release {
            run-checked cargo -- rustc --locked --release -p stem-mqtt-blood-facade --lib --crate-type cdylib
        } else {
            run-checked cargo -- rustc --locked -p stem-mqtt-blood-facade --lib --crate-type cdylib
        }
    }
    mkdir ($output | path join vendor)
    let lib = ($root | path join target $profile libmqtt_blood_facade.so)
    cp $lib ($output | path join vendor)
    cp ($root | path join packages blood stem_mqtt package.blood) ($output | path join package.blood)
    run-checked $generator -- $lib --out-dir $output --crate mqtt_blood_facade --namespace stem_mqtt
    print $"Experimental provider staged at ($output); see crates/mqtt-blood-facade/README.md for limitations."
}
