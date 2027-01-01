#!/usr/bin/env nu
# Linux x86-64: native Blood owns the socket across real process SIGKILL cuts.
# Usage: nu scripts/test_blood_durable_restart.nu /path/to/uniffi-bindgen-blood
# A temporary local provider and the project's broker binary are used; no
# dependencies or tools are installed, and no external network is contacted.

def run-checked [cmd: string, ...args: string] {
    run-external $cmd ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

def main [generator: path] {
    if $nu.os-info.name != "linux" or $nu.os-info.arch != "x86_64" {
        error make {msg: "durable Blood restart test currently supports Linux x86-64 only"}
    }
    let root = ($env.FILE_PWD | path dirname)
    let generator = ($generator | path expand)
    let target = ($env.CARGO_TARGET_DIR? | default ($root | path join target) | path expand)
    let scratch = (^mktemp -d | str trim)
    if $env.LAST_EXIT_CODE != 0 or ($scratch | is-empty) { error make {msg: "could not create scratch directory"} }
    try {
        let provider = ($scratch | path join provider)
        let worker = ($scratch | path join worker)
        let executable = ($scratch | path join blood-durable-worker)
        cd $root
        run-checked nu -- scripts/stage_blood_facade.nu $generator $provider
        with-env {CARGO_TARGET_DIR: $target} {
            run-checked cargo -- build --locked -p stem-mqtt-broker --bin mqtt-broker
        }
        mkdir $worker
        'Workspace { members: ["provider", "worker"] }' | save ($scratch | path join workspace.blood)
        'Package { name: "durable_restart", version: "0.1.0", deps: [Dep { name: "stem_mqtt", source: .Path { path: "../provider" }, allow_ffi: true }] }' | save ($worker | path join package.blood)
        cp ($root | path join tests bindings blood durable_restart main.blood) ($worker | path join main.blood)
        let libdir = ($provider | path join vendor)
        cd $worker
        with-env {LD_LIBRARY_PATH: $libdir, LIBRARY_PATH: $libdir, BLOOD_OFFLINE: "1"} {
            run-checked blood -- pkg lock --offline
            run-checked blood -- --db ($scratch | path join store) build main.blood -o $executable
            run-checked python3 -- ($root | path join scripts test_blood_durable_restart.py) $executable ($target | path join debug mqtt-broker) $scratch $libdir
        }
        cd $root
    } catch { |error|
        cd $root
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}
