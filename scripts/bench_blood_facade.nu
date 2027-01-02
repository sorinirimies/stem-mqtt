#!/usr/bin/env nu
use ./blood_manifest.nu vendor_manifest
# Loopback sanity benchmark, not a comparative or cross-platform performance claim.
# Usage: nu scripts/bench_blood_facade.nu /path/to/uniffi-bindgen-blood

def run-checked [cmd: string, ...args: string] {
    run-external $cmd ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

def main [generator: path] {
    let root = ($env.FILE_PWD | path dirname)
    let generator = ($generator | path expand)
    let scratch = (^mktemp -d | str trim)
    if $env.LAST_EXIT_CODE != 0 or ($scratch | is-empty) { error make {msg: "could not create scratch directory"} }
    try {
        let package = ($scratch | path join package)
        run-checked nu -- ($root | path join scripts stage_blood_facade.nu) $generator $package --release
        let checked = ($root | path join packages blood stem_mqtt)
        for file in [mqtt_blood_facade.blood uniffi_blood_copy.c uniffi_blood_async_stem_mqtt.c] {
            run-checked cmp -- ($checked | path join $file) ($package | path join $file)
        }
        # The staged provider links a local shared library, so compare the manifest in that shape.
        if (vendor_manifest (open ($checked | path join package.blood) --raw)) != (open ($package | path join package.blood) --raw) {
            error make {msg: $"($checked)/package.blood disagrees with the staged provider manifest"}
        }
        cp ($root | path join tests bindings blood bench main.blood) $package
        cd $package
        with-env {LD_LIBRARY_PATH: ($package | path join vendor), BLOOD_OFFLINE: "1"} {
            run-checked blood -- --version
            run-checked blood -- --db ($scratch | path join store) run --release mqtt_bench.main
        }
        cd $root
    } catch { |error|
        cd $root
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}
