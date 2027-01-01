#!/usr/bin/env nu
# Test-only callback-free ABI probe. This does not test an MQTT connection.
# Usage: nu scripts/test_blood_boundary.nu /absolute/path/to/uniffi-bindgen-blood

def run-checked [cmd: string, ...args: string] {
    run-external $cmd ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

def main [generator: path] {
    if $nu.os-info.name != "linux" or $nu.os-info.arch != "x86_64" {
        error make {msg: "Blood boundary probe has only been set up for Linux x86-64"}
    }
    let root = ($env.FILE_PWD | path dirname)
    let generator = ($generator | path expand)
    if not ($generator | path exists) { error make {msg: $"generator not found: ($generator)"} }
    let fixture = ($root | path join tests bindings blood)
    let manifest = ($fixture | path join fixture Cargo.toml)
    let cargo_target = ($root | path join target blood-boundary-fixture)
    let lib = ($cargo_target | path join debug libblood_mqtt_boundary_probe.so)
    print "Blood compiler:"
    run-checked blood -- --version
    print "Generator:"
    run-checked $generator -- --version
    with-env {CARGO_TARGET_DIR: $cargo_target} {
        run-checked cargo -- test --locked --manifest-path $manifest
        run-checked cargo -- build --locked --manifest-path $manifest
    }
    let scratch = (^mktemp -d | str trim)
    if $env.LAST_EXIT_CODE != 0 or ($scratch | is-empty) { error make {msg: "could not create scratch directory"} }
    try {
        let package = ($scratch | path join package)
        let vendor = ($package | path join vendor)
        mkdir $vendor
        cp ($fixture | path join package.blood) $package
        cp ($fixture | path join lib_tests.blood) $package
        cp $lib $vendor
        run-checked $generator -- $lib --out-dir $package --crate blood_mqtt_boundary_probe
        let old_loader = ($env.LD_LIBRARY_PATH? | default "")
        let loader = if $old_loader == "" { $vendor } else { $"($vendor):($old_loader)" }
        cd $package
        with-env {LD_LIBRARY_PATH: $loader, BLOOD_OFFLINE: "1"} {
            let store = ($scratch | path join store)
            run-checked blood -- --db $store test
            run-checked blood -- --db $store check
            run-checked blood -- --db $store lint
        }
        cd $root
    } catch { |error|
        cd $root
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}
