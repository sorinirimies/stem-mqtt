use std/assert
use runner.nu run-tests

def "test release assets: complete artifacts required and Blood metadata verified byte for byte" [] {
    let root = ($env.CURRENT_FILE | path dirname | path join .. .. | path expand)
    let verify = ($root | path join scripts ci verify_release_assets.sh)
    let glibc = ($root | path join scripts ci blood_glibc_requirement.sh)
    let scratch = (^mktemp -d | str trim)
    try {
        # A real dynamically linked ELF, not a stand-in that bypasses readelf.
        'extern int puts(const char *); void fixture(void) { puts("fixture"); }' | save ($scratch | path join fixture.c)
        ^cc -shared -fPIC -o ($scratch | path join libmqtt_blood_facade.so) ($scratch | path join fixture.c)
        assert equal $env.LAST_EXIT_CODE 0
        do { cd $scratch; ^sha256sum libmqtt_blood_facade.so | save libmqtt_blood_facade.so.sha256 }
        do { ^bash $glibc ($scratch | path join libmqtt_blood_facade.so) | save ($scratch | path join blood-facade-glibc.txt) }
        assert equal $env.LAST_EXIT_CODE 0
        "0123456789abcdef0123456789abcdef01234567\n" | save ($scratch | path join blood-facade-source.txt)
        with-env { RELEASE_SHA: "0123456789abcdef0123456789abcdef01234567", RELEASE_VERSION: "1.2.3" } {
            let required = (^bash $verify --list-non-python | lines)
            assert equal ($required | length) 26
            for name in $required { "fixture" | save ($scratch | path join $name) }
            for crate in [client broker] {
                for platform in [manylinux macosx win] {
                    "wheel" | save ($scratch | path join $"stem_mqtt_($crate)-1.2.3-py3-none-($platform)_x.whl")
                }
            }
            assert equal (do { ^bash $verify $scratch } | complete | get exit_code) 0
            # Each missing or empty non-Python artifact must stop publication.
            for name in $required {
                let file = ($scratch | path join $name)
                rm $file
                assert ((do { ^bash $verify $scratch } | complete | get exit_code) != 0) $"missing artifact not detected: ($name)"
                "" | save $file
                assert ((do { ^bash $verify $scratch } | complete | get exit_code) != 0) $"empty artifact not detected: ($name)"
                "fixture" | save -f $file
            }
            rm ($scratch | path join stem_mqtt_broker-1.2.3-py3-none-macosx_x.whl)
            assert ((do { ^bash $verify $scratch } | complete | get exit_code) != 0)
            "wheel" | save ($scratch | path join stem_mqtt_broker-1.2.3-py3-none-macosx_x.whl)
            # wc -l is still one when this extra line has no trailing newline.
            ^bash -c 'printf extra >> "$1"' -- ($scratch | path join libmqtt_blood_facade.so.sha256)
            assert ((do { ^bash $verify $scratch } | complete | get exit_code) != 0)
            do { cd $scratch; ^sha256sum libmqtt_blood_facade.so | save -f libmqtt_blood_facade.so.sha256 }
            "GLIBC_minimum=0.1" | save -f ($scratch | path join blood-facade-glibc.txt)
            assert ((do { ^bash $verify $scratch } | complete | get exit_code) != 0)
            do { ^bash $glibc ($scratch | path join libmqtt_blood_facade.so) | save -f ($scratch | path join blood-facade-glibc.txt) }
            "different" | save -f ($scratch | path join blood-facade-source.txt)
            assert ((do { ^bash $verify $scratch } | complete | get exit_code) != 0)
            "0123456789abcdef0123456789abcdef01234567\n" | save -f ($scratch | path join blood-facade-source.txt)
            "modified" | save -f ($scratch | path join libmqtt_blood_facade.so)
            assert ((do { ^bash $verify $scratch } | complete | get exit_code) != 0)
            # Even a valid checksum cannot turn an invalid ELF into a library.
            do { cd $scratch; ^sha256sum libmqtt_blood_facade.so | save -f libmqtt_blood_facade.so.sha256 }
            assert ((do { ^bash $verify $scratch } | complete | get exit_code) != 0)
        }
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}

def main [] { run-tests }
