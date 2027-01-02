use std/assert
use runner.nu run-tests
use ../blood_manifest.nu [vendor_manifest archive_manifest plan_pin_update pin_of]

def committed [] {
    open ($env.CURRENT_FILE | path dirname | path join .. .. packages blood stem_mqtt package.blood) --raw
}

def "test blood manifest: the vendored shape links vendor and never downloads" [] {
    let vendored = (vendor_manifest (committed))
    assert ($vendored | str contains 'lib_dirs: ["vendor"]')
    assert (not ($vendored | str contains 'archives:'))
    # Idempotent: staging then re-staging must not duplicate the link directory.
    assert equal (vendor_manifest $vendored) $vendored
}

def "test blood manifest: the released shape pins the archive and drops vendor" [] {
    let sha = (1..32 | each { "ab" } | str join)
    let released = (archive_manifest (committed) "https://example.invalid/a.tar.gz" $sha)
    assert ($released | str contains $"sha256: \"($sha)\"")
    assert ($released | str contains 'target: "linux-x64"')
    assert (not ($released | str contains 'lib_dirs'))
    # `archives` belongs to `Ffi`, so it must sit beside `symbols`, not inside `Link`.
    let lines = ($released | lines)
    let symbols = ($lines | enumerate | where {|row| $row.item =~ 'symbols:' } | get -o 0.index)
    let archives = ($lines | enumerate | where {|row| $row.item =~ 'archives:' } | get -o 0.index)
    let link = ($lines | enumerate | where {|row| $row.item =~ 'Link' } | get -o 0.index)
    assert equal $archives ($symbols + 1)
    assert ($archives < $link)
}

def "test blood manifest: both shapes keep the authored symbols and C sources" [] {
    let text = (committed)
    for shape in [(vendor_manifest $text) (archive_manifest $text "https://example.invalid/a.tar.gz" (1..32 | each { "cd" } | str join))] {
        assert ($shape | str contains 'uniffi_mqtt_blood_facade_*')
        assert ($shape | str contains 'uniffi_blood_async_stem_mqtt.c')
        assert ($shape | str contains 'mqtt_blood_facade')
    }
}

def released [sha: string, url: string] {
    archive_manifest (committed) $url $sha
}

def "test blood manifest: stage 1 has no pin and a bump changes nothing" [] {
    let unpinned = (vendor_manifest (committed))
    assert equal (pin_of $unpinned) null
    let built = (1..32 | each { "ab" } | str join)
    let plan = (plan_pin_update $unpinned $built)
    assert equal $plan.action "none"
    assert ($plan.reason | str contains "stage 1")
}

def "test blood manifest: unchanged bytes need no re-pin" [] {
    let sha = (1..32 | each { "ab" } | str join)
    let text = (released $sha "https://example.invalid/v1/a.tar.gz")
    assert equal (plan_pin_update $text $sha).action "none"
}

def "test blood manifest: changed bytes without a new URL are refused" [] {
    let sha = (1..32 | each { "ab" } | str join)
    let other = (1..32 | each { "cd" } | str join)
    let text = (released $sha "https://example.invalid/v1/a.tar.gz")
    let plan = (plan_pin_update $text $other)
    assert equal $plan.action "error"
    assert ($plan.reason | str contains "new write-once URL")
}

def "test blood manifest: the same URL may not change bytes" [] {
    let sha = (1..32 | each { "ab" } | str join)
    let other = (1..32 | each { "cd" } | str join)
    let url = "https://example.invalid/v1/a.tar.gz"
    let plan = (plan_pin_update (released $sha $url) $other $url)
    assert equal $plan.action "error"
    assert ($plan.reason | str contains "write-once")
}

def "test blood manifest: new bytes at a new URL re-pin" [] {
    let sha = (1..32 | each { "ab" } | str join)
    let other = (1..32 | each { "cd" } | str join)
    let new_url = "https://example.invalid/v2/a.tar.gz"
    let plan = (plan_pin_update (released $sha "https://example.invalid/v1/a.tar.gz") $other $new_url)
    assert equal $plan.action "repin"
    assert equal $plan.url $new_url
}

def main [] { run-tests }
