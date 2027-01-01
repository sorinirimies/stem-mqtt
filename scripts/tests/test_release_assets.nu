use std/assert
use runner.nu run-tests

def "test release assets: missing wheels, modified facade and source mismatch fail closed" [] {
    let root = ($env.CURRENT_FILE | path dirname | path join .. .. | path expand)
    let verify = ($root | path join scripts ci verify_release_assets.sh)
    let scratch = (^mktemp -d | str trim)
    try {
        "sample native library" | save ($scratch | path join libmqtt_blood_facade.so)
        do { cd $scratch; ^sha256sum libmqtt_blood_facade.so | save libmqtt_blood_facade.so.sha256 }
        "0123456789abcdef0123456789abcdef01234567" | save ($scratch | path join blood-facade-source.txt)
        for crate in [client broker] {
            for platform in [manylinux macosx win] {
                "wheel" | save ($scratch | path join $"stem_mqtt_($crate)-1.2.3-py3-none-($platform)_x.whl")
            }
        }
        with-env { RELEASE_SHA: "0123456789abcdef0123456789abcdef01234567", RELEASE_VERSION: "1.2.3" } {
            assert equal (do { ^bash $verify $scratch } | complete | get exit_code) 0
            rm ($scratch | path join stem_mqtt_broker-1.2.3-py3-none-macosx_x.whl)
            assert ((do { ^bash $verify $scratch } | complete | get exit_code) != 0)
            "wheel" | save ($scratch | path join stem_mqtt_broker-1.2.3-py3-none-macosx_x.whl)
            "modified" | save -f ($scratch | path join libmqtt_blood_facade.so)
            assert ((do { ^bash $verify $scratch } | complete | get exit_code) != 0)
            do { cd $scratch; ^sha256sum libmqtt_blood_facade.so | save -f libmqtt_blood_facade.so.sha256 }
            "different" | save -f ($scratch | path join blood-facade-source.txt)
            assert ((do { ^bash $verify $scratch } | complete | get exit_code) != 0)
        }
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}

def main [] { run-tests }
