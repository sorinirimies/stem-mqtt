use std/assert
use runner.nu run-tests
use ../ci/verify_release_publish.nu plan_publish

const ARCHIVE = "libmqtt_blood_facade-linux-x64.tar.gz"
const DIGEST = "02b7db159f9bda6c111eb7461b8ef19212f954acb39f284514afe5ed74de8b44"

def manifest [sha: string] {
    $"Package {\n    name: \"stem_mqtt\"\n    ffi: Ffi {\n        archives: [Archive { target: \"linux-x64\", url: \"https://example.invalid/a.tar.gz\", sha256: \"($sha)\" }]\n    }\n}\n"
}

def local [] {
    [{name: $ARCHIVE, sha: $DIGEST} {name: "mqtt-client-1.2.3.tar.gz", sha: (1..32 | each { "aa" } | str join)}]
}

def "test publish plan: a fresh release with no existing assets is allowed" [] {
    let plan = (plan_publish "v1.2.3" (manifest $DIGEST) (local) [] $ARCHIVE)
    assert equal $plan.problems []
}

def "test publish plan: the build must match the digest pinned at the tag" [] {
    let other = (1..32 | each { "cd" } | str join)
    let plan = (plan_publish "v1.2.3" (manifest $other) (local) [] $ARCHIVE)
    assert equal ($plan.problems | length) 1
    assert ($plan.problems | first | str contains "pinned bytes may not change")
}

def "test publish plan: replacing an asset with different bytes is refused" [] {
    let existing = [{name: $ARCHIVE, digest: $"sha256:($DIGEST)"} {name: "mqtt-client-1.2.3.tar.gz", digest: "sha256:bbbb"} ]
    let plan = (plan_publish "v1.2.3" (manifest $DIGEST) (local) $existing $ARCHIVE)
    assert equal ($plan.problems | length) 1
    assert ($plan.problems | first | str contains "write-once")
}

def "test publish plan: re-uploading identical bytes is idempotent" [] {
    let existing = [{name: $ARCHIVE, digest: $"sha256:($DIGEST)"} {name: "mqtt-client-1.2.3.tar.gz", digest: $"sha256:(1..32 | each { "aa" } | str join)"} ]
    let plan = (plan_publish "v1.2.3" (manifest $DIGEST) (local) $existing $ARCHIVE)
    assert equal $plan.problems []
}

def "test publish plan: an existing asset without a digest cannot be proven idempotent" [] {
    let existing = [{name: $ARCHIVE, digest: ""}]
    let plan = (plan_publish "v1.2.3" (manifest $DIGEST) (local) $existing $ARCHIVE)
    assert equal ($plan.problems | length) 1
    assert ($plan.problems | first | str contains "without a recorded digest")
}

def "test publish plan: stage 1 publishes the archive without a pin" [] {
    let unpinned = "Package {\n    name: \"stem_mqtt\"\n}\n"
    let plan = (plan_publish "v1.2.3" $unpinned (local) [] $ARCHIVE)
    assert equal $plan.problems []
}

def main [] { run-tests }
