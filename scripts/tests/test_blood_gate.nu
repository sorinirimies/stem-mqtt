#!/usr/bin/env nu
use std/assert
use runner.nu *
use ../ci/blood_gate.nu [GENERATOR_REV verify_blood_version verify_generator]
use ../ci/blood_setup.nu [BLOOD_SHA256 BLOOD_URL verify_digest]
use ../test_blood_consumer.nu [verify_generated_files]

def "test blood gate: rejects unsupported compiler versions" [] {
    verify_blood_version "blood 0.0.30 (fixture)"
    assert error { verify_blood_version "blood 0.0.29 (older)" }
    assert error { verify_blood_version "blood 0.0.28 (older)" }
    assert error { verify_blood_version "blood 0.0.25 (older)" }
    assert error { verify_blood_version "blood 0.0.300 (wrong)" }
}

def "test blood gate: requires an exact clean generator checkout" [] {
    assert (($GENERATOR_REV | str length) == 40)
    let scratch = (mktemp --directory)
    try {
        ^git -C $scratch init -q
        assert error { verify_generator $scratch }
        assert error { verify_generator ($scratch | path join missing) }
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}

def "test blood setup: pins and verifies the compiler archive" [] {
    assert ($BLOOD_URL | str ends-with "/v0.0.30/blood-0.0.30-linux-x86_64.tar.gz")
    assert ($BLOOD_SHA256 == "634709a5df3dcea0b6922ad6d48c426cfe92987f1457c4a13e678ab4915cf1ab")
    verify_digest $BLOOD_SHA256
    assert error { verify_digest ("0" | fill -a right -c "0" -w 64) }
}

def "test blood gate: generated Blood and C drift or missing outputs fail" [] {
    let scratch = (mktemp --directory)
    let checked = ($scratch | path join checked)
    let stage = ($scratch | path join stage)
    mkdir $checked $stage
    let names = [mqtt_blood_facade.blood uniffi_blood_copy.c uniffi_blood_async_stem_mqtt.c package.blood]
    try {
        for name in $names {
            "fixture" | save ($checked | path join $name)
            "fixture" | save ($stage | path join $name)
        }
        verify_generated_files $checked $stage
        for name in [mqtt_blood_facade.blood uniffi_blood_copy.c uniffi_blood_async_stem_mqtt.c] {
            "drift" | save --force ($checked | path join $name)
            assert error { verify_generated_files $checked $stage }
            "fixture" | save --force ($checked | path join $name)
        }
        rm ($stage | path join uniffi_blood_copy.c)
        assert error { verify_generated_files $checked $stage }
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}

def "test blood gate: wired into CI and the release dependency graph" [] {
    let root = ($env.FILE_PWD | path join .. .. | path expand)
    let ci = (open --raw ($root | path join .github workflows ci.yml))
    let release = (open --raw ($root | path join .github workflows release.yml))
    let reusable = (open --raw ($root | path join .github workflows blood-gate.yml))
    let gitea_release = (open --raw ($root | path join .gitea workflows release.yml))
    assert ($reusable | str contains 'blood-0.0.30')
    assert ($gitea_release | str contains 'blood-0.0.30')
    assert (not ($reusable | str contains 'blood-0.0.29'))
    assert (not ($gitea_release | str contains 'blood-0.0.29'))
    assert ($ci | str contains 'uses: ./.github/workflows/blood-gate.yml')
    assert ($release | str contains 'uses: ./.github/workflows/blood-gate.yml')
    assert ($release | str contains 'needs: [validate, blood]')
    assert ($reusable | str contains 'nu scripts/ci/blood_gate.nu')
    assert ($reusable | str contains $GENERATOR_REV)
}

def main [] { run-tests }
