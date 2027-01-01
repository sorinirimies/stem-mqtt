#!/usr/bin/env nu
# Validate an unpublished staged provider as a separate local Blood dependency.
# Usage: nu scripts/test_blood_consumer.nu /path/to/uniffi-bindgen-blood

def run-checked [cmd: string, ...args: string] {
    run-external $cmd ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

# The three sources are generated; package.blood is copied into the stage and
# also compared to catch staging mistakes, not to validate its authored content.
export def verify_generated_files [checked: path, provider: path] {
    for file in [mqtt_blood_facade.blood uniffi_blood_copy.c uniffi_blood_async_stem_mqtt.c package.blood] {
        let result = (do { ^cmp -- ($checked | path join $file) ($provider | path join $file) } | complete)
        if $result.exit_code != 0 {
            error make {msg: $"Blood package differs from staged output: ($file) — ($result.stdout | str trim) ($result.stderr | str trim)"}
        }
    }
}

def main [generator: path] {
    let root = ($env.FILE_PWD | path dirname)
    let generator = ($generator | path expand)
    let scratch = (^mktemp -d | str trim)
    if $env.LAST_EXIT_CODE != 0 or ($scratch | is-empty) { error make {msg: "could not create scratch directory"} }
    try {
        let provider = ($scratch | path join provider)
        let consumer = ($scratch | path join consumer)
        run-checked nu -- ($root | path join scripts stage_blood_facade.nu) $generator $provider
        let checked = ($root | path join packages blood stem_mqtt)
        verify_generated_files $checked $provider
        mkdir $consumer
        'Workspace { members: ["provider", "consumer"] }' | save ($scratch | path join workspace.blood)
        let manifest = ($consumer | path join package.blood)
        'Package { name: "consumer", version: "0.1.0", deps: [Dep { name: "stem_mqtt", source: .Path { path: "../provider" } }] }' | save $manifest
        cp ($root | path join tests bindings blood consumer lib_tests.blood) $consumer
        let libdir = ($provider | path join vendor)
        # Blood's pure test cohort does not inherit LD_LIBRARY_PATH. Give its
        # link an explicit trusted fixture runpath, independent of LD_RUN_PATH
        # (which some hosted linkers ignore). The wrapper verifies the real ELF.
        let clang = (which clang | first | get path)
        let wrapper_dir = ($scratch | path join compiler)
        mkdir $wrapper_dir
        cp ($root | path join scripts blood_consumer_clang.sh) ($wrapper_dir | path join clang)
        run-checked chmod -- +x ($wrapper_dir | path join clang)
        let path_marker = ($scratch | path join path-cohort-verified)
        let git_marker = ($scratch | path join git-cohort-verified)
        let compiler_env = {
            PATH: ([$wrapper_dir] | append $env.PATH)
            BLOOD_TEST_CC: "clang"
            # A discovered lld can otherwise bypass the clang runpath wrapper.
            BLOOD_DIRECT_LD: "0"
            # Exercise the native pure cohort even if the caller disabled it.
            BLOOD_TEST_COHORT: "1"
            BLOOD_CONSUMER_CLANG: $clang
            BLOOD_CONSUMER_LIBDIR: $libdir
        }
        cd $consumer
        with-env ($compiler_env | merge {LD_LIBRARY_PATH: $libdir, LIBRARY_PATH: $libdir, BLOOD_OFFLINE: "1", BLOOD_CONSUMER_COHORT_MARKER: $path_marker}) {
            hide-env -i LD_RUN_PATH BLOOD_TEST_VM
            run-checked blood -- --version
            run-checked blood -- pkg lock --offline
            let denied = (do { ^blood --db ($scratch | path join denied-store) test } | complete)
            if $denied.exit_code == 0 or not (($denied.stdout + $denied.stderr) | str contains 'allow_ffi: true') {
                error make {msg: $"expected an explicit allow_ffi rejection: ($denied.stdout)($denied.stderr)"}
            }
            'Package { name: "consumer", version: "0.1.0", deps: [Dep { name: "stem_mqtt", source: .Path { path: "../provider" }, allow_ffi: true }] }' | save --force $manifest
            run-checked blood -- pkg lock --offline
            if ($path_marker | path exists) { rm $path_marker }
            run-checked blood -- --db ($scratch | path join store) test
            if not ($path_marker | path exists) { error make {msg: "Path consumer's native cohort runpath was not verified"} }
            run-checked blood -- --db ($scratch | path join store) check
            run-checked blood -- --db ($scratch | path join store) lint
        }
        # A disposable, local-only Git repository tests the same subdirectory
        # shape as the monorepo. It deliberately omits the native library.
        let repo = ($scratch | path join source-repo)
        let git_provider = ($repo | path join packages blood stem_mqtt)
        let git_consumer = ($scratch | path join git-consumer)
        mkdir $git_provider $git_consumer
        for file in [mqtt_blood_facade.blood uniffi_blood_copy.c uniffi_blood_async_stem_mqtt.c package.blood] {
            cp ($checked | path join $file) $git_provider
        }
        cp ($root | path join tests bindings blood consumer lib_tests.blood) $git_consumer
        run-checked git -- -C $repo init -q
        run-checked git -- -C $repo -c core.hooksPath=/dev/null add -- packages/blood/stem_mqtt
        run-checked git -- -C $repo -c core.hooksPath=/dev/null -c user.name=Fixture -c user.email=fixture@example.invalid commit -q -m fixture
        let revision = (^git -C $repo rev-parse HEAD | str trim)
        if $env.LAST_EXIT_CODE != 0 { error make {msg: "cannot read disposable Git revision"} }
        $'Package { name: "consumer", version: "0.1.0", deps: [Dep { name: "stem_mqtt", source: .Git { url: "file://($repo)", rev: "($revision)", path: "packages/blood/stem_mqtt" }, allow_ffi: true }] }' | save ($git_consumer | path join package.blood)
        cd $git_consumer
        with-env ($compiler_env | merge {LD_LIBRARY_PATH: $libdir, LIBRARY_PATH: $libdir, BLOOD_PKG_ALLOW_LOCAL: "1", BLOOD_PKG_CACHE: ($scratch | path join cache), BLOOD_CONSUMER_COHORT_MARKER: $git_marker}) {
            hide-env -i BLOOD_OFFLINE LD_RUN_PATH BLOOD_TEST_VM
            run-checked blood -- pkg lock
            run-checked blood -- --db ($scratch | path join git-store) test
            if not ($git_marker | path exists) { error make {msg: "Git consumer's native cohort runpath was not verified"} }
            run-checked blood -- --db ($scratch | path join git-store) check
        }
        cd $root
    } catch { |error|
        cd $root
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}
