use std/assert
use runner.nu run-tests

def "test blood glibc: sorts versions, accounts for DT_RELR and rejects unknown ABI tags" [] {
    let root = ($env.CURRENT_FILE | path dirname | path join .. .. | path expand)
    let script = ($root | path join scripts ci blood_glibc_requirement.sh)
    let scratch = (^mktemp -d | str trim)
    try {
        let fake = ($scratch | path join readelf)
        '#!/bin/sh
if [ "$1" = "--file-header" ]; then
  printf "Class: ELF64\nType: DYN\nMachine: Advanced Micro Devices X86-64\n"
else
  printf "%s\n" "$MOCK_VERSIONS"
fi
' | save $fake
        ^chmod +x $fake
        with-env { PATH: ([$scratch] | append $env.PATH) } {
            let normal = (with-env { MOCK_VERSIONS: "Name: GLIBC_2.9\nName: GLIBC_2.34" } { do { ^bash $script fixture } | complete })
            assert equal $normal.exit_code 0
            assert equal ($normal.stdout | str trim) "GLIBC_minimum=2.34"
            let relr = (with-env { MOCK_VERSIONS: "Name: GLIBC_2.34\nName: GLIBC_ABI_DT_RELR" } { do { ^bash $script fixture } | complete })
            assert equal $relr.exit_code 0
            assert equal ($relr.stdout | str trim) "GLIBC_minimum=2.36"
            let unknown = (with-env { MOCK_VERSIONS: "Name: GLIBC_PRIVATE" } { do { ^bash $script fixture } | complete })
            assert ($unknown.exit_code != 0)
            let empty = (with-env { MOCK_VERSIONS: "" } { do { ^bash $script fixture } | complete })
            assert ($empty.exit_code != 0)
        }
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}

def main [] { run-tests }
