#!/usr/bin/env nu
# Runs the Rust test binaries on iDroid's `ikernel` (https://github.com/tiann/iDroid), which
# stands in for Apple's kernel on arm64 Linux. Two halves, because the Darwin binaries can only
# be linked with Apple's SDK (a Mac) and ikernel only runs on arm64 (Linux or an Android phone):
#
#   nu scripts/ci/idroid_tests.nu build <dir>   on a Mac with Xcode: test binaries for iOS -> <dir>
#   nu scripts/ci/idroid_tests.nu run <dir>     on arm64 Linux with Docker: runs each in iDroid
#
# The first `run` downloads Apple's iOS firmware (~11 GB) into the docker volume idroid-data.
# Experimental: ikernel is a work in progress, so a failure may be an unimplemented syscall.
const TARGET = "aarch64-apple-ios"
const IMAGE = "ghcr.io/tiann/idroid:latest"
const VOLUME = "idroid-data"
const CRATES = ["stem-mqtt-proto" "stem-mqtt-client-blocking" "stem-mqtt-client" "stem-mqtt-broker"]

# The test executables cargo reports for a --message-format=json run.
export def executables [messages: string] {
    $messages | lines | where {|l| $l starts-with "{" } | each { from json }
    | where {|m| ($m.reason? == "compiler-artifact") and ($m.profile?.test? | default false) and ($m.executable? != null) }
    | get executable
}

def "main build" [out: string] {
    let args = $CRATES | each {|c| ["-p" $c] } | flatten
    let messages = cargo test --no-run --target $TARGET --message-format json ...$args | complete
    if $messages.exit_code != 0 { print $messages.stderr; exit 1 }
    mkdir $out
    executables $messages.stdout | each {|e| cp $e $out; print $"built ($e | path basename)" }
    null
}

def "main run" [dir: string] {
    let bundle = $dir | path expand
    docker volume create $VOLUME | ignore
    # First start prepares the root (and downloads the firmware) when the volume is empty.
    docker run --rm --platform linux/arm64 --security-opt seccomp=unconfined -e IDROID_WEB_PORT=0 -v $"($VOLUME):/data" -v $"($bundle):/bundle:ro" --entrypoint /bin/sh $IMAGE -c "test -f /data/root/.system-volume || /opt/idroid/docker/entrypoint.sh /bin/true; mkdir -p /data/root/usr/local/bin && cp /bundle/* /data/root/usr/local/bin/ && chmod 755 /data/root/usr/local/bin/*"
    mut failed = []
    for t in (ls $bundle | get name | path basename) {
        let r = docker run --rm --platform linux/arm64 --security-opt seccomp=unconfined -e IDROID_WEB_PORT=0 -v $"($VOLUME):/data" $IMAGE $"/usr/local/bin/($t)" | complete
        let ok = $r.exit_code == 0 and ($r.stdout =~ 'test result: ok')
        print $"(if $ok { 'ok     ' } else { 'FAILED ' }) ($t)"
        if not $ok { print $r.stdout; print $r.stderr; $failed = ($failed | append $t) }
    }
    if ($failed | is-not-empty) { exit 1 }
}

def main [] { print "nu scripts/ci/idroid_tests.nu build <dir> | run <dir>" }
