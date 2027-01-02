#!/usr/bin/env nu
use ./blood_manifest.nu vendor_manifest
# Stage an *experimental* local Blood provider; this does not publish it.
# Usage: nu scripts/stage_blood_facade.nu /path/to/uniffi-bindgen-blood /new/output/directory [--release | --native-library /path/to/libmqtt_blood_facade.so]

def run-checked [cmd: string, ...args: string] {
    run-external $cmd ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

def main [generator: path, output: path, --release, --native-library: path] {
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
    if $release and $native_library != null { error make {msg: "choose --release or --native-library, not both"} }
    let lib = if $native_library != null {
        let provided = ($native_library | path expand)
        if not ($provided | path exists) { error make {msg: $"native library not found: ($provided)"} }
        $provided
    } else {
        let profile = if $release { "release" } else { "debug" }
        let target = ($env.CARGO_TARGET_DIR? | default ($root | path join target) | path expand)
        with-env {CARGO_TARGET_DIR: $target, CARGO_PROFILE_DEV_STRIP: "none", CARGO_PROFILE_RELEASE_STRIP: "none"} {
            if $release {
                run-checked cargo -- rustc --locked --release -p stem-mqtt-blood-facade --lib --crate-type cdylib
            } else {
                run-checked cargo -- rustc --locked -p stem-mqtt-blood-facade --lib --crate-type cdylib
            }
        }
        $target | path join $profile libmqtt_blood_facade.so
    }
    mkdir ($output | path join vendor)
    cp $lib ($output | path join vendor)
    # The staged provider links the shared library beside it instead of downloading the published
    # static archive: the offline Blood gate stays hermetic and still exercises shared linking.
    let manifest = (open ($root | path join packages blood stem_mqtt package.blood) --raw)
    vendor_manifest $manifest | save --force ($output | path join package.blood)
    run-checked $generator -- $lib --out-dir $output --crate mqtt_blood_facade --namespace stem_mqtt
    print $"Experimental provider staged at ($output); see crates/mqtt-blood-facade/README.md for limitations."
}
