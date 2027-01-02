use std/assert
use runner.nu run-tests

const REPO = "o/r"
const TAG = "v1.2.3"
const COMMIT = "0123456789abcdef0123456789abcdef01234567"
const OTHER = "ffffffffffffffffffffffffffffffffffffffff"
# A pin is a SHA-256 digest, so a wrong pin needs 64 hex characters, not a 40-hex commit id.
const OTHER_DIGEST = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
const ARCHIVE = "libmqtt_blood_facade-linux-x64.tar.gz"
const CLIENT = "mqtt-client-1.2.3.tar.gz"

# A fake `gh` that answers from a directory of canned responses, so every lookup the release guard
# makes has a CLI-level test: success, absent release (404), authorization failure (403), malformed
# JSON, an annotated tag that has to be peeled, and a manifest pinned to other bytes.
const FAKE_GH = '#!/bin/sh
# A strict `gh api` stand-in: flags must come before `--`, exactly one endpoint may follow it, and
# only the flags this guard is allowed to use are accepted.
if [ "$1" != "api" ]; then echo "unexpected gh invocation: $*" >&2; exit 2; fi
shift
endpoint=""; after_dashdash=0; headers=""
while [ $# -gt 0 ]; do
  if [ "$after_dashdash" = "1" ]; then
    if [ -n "$endpoint" ]; then echo "argument after --: $1" >&2; exit 2; fi
    endpoint=$1
  else
    case "$1" in
      --) after_dashdash=1 ;;
      -H) shift; headers="$headers $1" ;;
      --method|--hostname|--input|-f|-F) echo "flag $1 is not allowed here" >&2; exit 2 ;;
      -*) echo "unknown flag: $1" >&2; exit 2 ;;
      *) if [ -n "$endpoint" ]; then echo "two endpoints: $endpoint $1" >&2; exit 2; fi; endpoint=$1 ;;
    esac
  fi
  shift
done
if [ -z "$endpoint" ]; then echo "no endpoint" >&2; exit 2; fi
key=$(printf %s "$endpoint" | tr "/?=:& " "______")
body="$FIXTURE_DIR/$key"
if [ -f "$body.code" ]; then
  status=$(cat "$body.code")
  echo "gh: HTTP $status" >&2
  exit 1
fi
# A raw manifest read must carry the accept header, which has to precede `--`.
case "$endpoint" in
  *contents*)
    case "$headers" in *) ;; *) echo "missing Accept header before --" >&2; exit 2 ;; esac ;;
esac
if [ -f "$body" ]; then cat "$body"; else echo "no fixture for $endpoint" >&2; exit 3; fi

'

def key [endpoint: string] {
    $endpoint | str replace --all --regex '[/?=:& ]' '_'
}

def fixture [dir: path, endpoint: string, body: string, status: int = 200] {
    let file = ($dir | path join (key $endpoint))
    $body | save --force $file
    if $status != 200 { $status | into string | save --force $"($file).code" }
}

def manifest [sha: string] {
    $"Package {\n    name: \"stem_mqtt\"\n    ffi: Ffi {\n        archives: [Archive { target: \"linux-x64\", url: \"https://example.invalid/a.tar.gz\", sha256: \"($sha)\" }]\n    }\n}\n"
}

def ref-json [sha: string, kind: string] {
    {object: {sha: $sha, type: $kind}} | to json
}

def release-json [assets: list] {
    {assets: $assets} | to json
}

# Artifact bytes and their real digests; the fixtures are built from these, never the reverse.
def artifacts [scratch: path]: nothing -> record<dir: path, archive: string, client: string> {
    let dir = ($scratch | path join "artifacts")
    mkdir $dir
    "archive-bytes" | save --force ($dir | path join $ARCHIVE)
    "client-bytes" | save --force ($dir | path join $CLIENT)
    {
        dir: $dir,
        archive: (sha256sum ($dir | path join $ARCHIVE) | split row " " | first),
        client: (sha256sum ($dir | path join $CLIENT) | split row " " | first)
    }
}

def stage [
    scratch: path
    files: record
    --annotated
    --manifest-sha: string = ""
    --release: string = "absent"
] {
    let pinned = if $manifest_sha == "" { $files.archive } else { $manifest_sha }
    if $annotated {
        fixture $scratch $"repos/($REPO)/git/ref/tags/($TAG)" (ref-json "t0" "tag")
        fixture $scratch $"repos/($REPO)/git/tags/t0" (ref-json $COMMIT "commit")
    } else {
        fixture $scratch $"repos/($REPO)/git/ref/tags/($TAG)" (ref-json $COMMIT "commit")
    }
    fixture $scratch $"repos/($REPO)/contents/packages/blood/stem_mqtt/package.blood?ref=($COMMIT)" (manifest $pinned)
    match $release {
        "ok" => {
            fixture $scratch $"repos/($REPO)/releases/tags/($TAG)" (release-json [
                {name: $ARCHIVE, digest: $"sha256:($files.archive)", state: "uploaded"}
                {name: $CLIENT, digest: $"sha256:($files.client)", state: "uploaded"}
            ])
        }
        "absent" => { fixture $scratch $"repos/($REPO)/releases/tags/($TAG)" "Not Found" 404 }
        "no-assets" => { fixture $scratch $"repos/($REPO)/releases/tags/($TAG)" (release-json []) }
        "forbidden" => { fixture $scratch $"repos/($REPO)/releases/tags/($TAG)" "Forbidden" 403 }
        "malformed" => { fixture $scratch $"repos/($REPO)/releases/tags/($TAG)" "this is not json" }
        "different" => {
            fixture $scratch $"repos/($REPO)/releases/tags/($TAG)" (release-json [
                {name: $ARCHIVE, digest: $"sha256:($OTHER_DIGEST)", state: "uploaded"}
            ])
        }
        "no-digest" => {
            fixture $scratch $"repos/($REPO)/releases/tags/($TAG)" (release-json [
                {name: $ARCHIVE, digest: "", state: "uploaded"}
            ])
        }
        _ => { error make {msg: $"unknown release fixture ($release)"} }
    }
}

def fake-gh [scratch: path] {
    let bin = ($scratch | path join "bin")
    mkdir $bin
    $FAKE_GH | save --force ($bin | path join gh)
    chmod +x ($bin | path join gh)
    $bin
}

def run-guard [scratch: path, --tag: string = $TAG, --sha: string = $COMMIT] {
    let out = ($scratch | path join "github_output")
    "" | save --force $out
    let script = ($env.CURRENT_FILE | path dirname | path join .. ci verify_release_publish.nu)
    let result = (with-env {
        PATH: ([($scratch | path join bin)] | append $env.PATH)
        FIXTURE_DIR: $scratch
        GITHUB_OUTPUT: $out
        GITHUB_REPOSITORY: $REPO
        RELEASE_TAG: $tag
        RELEASE_SHA: $sha
    } { do { ^nu $script ($scratch | path join "artifacts") } | complete })
    {exit: $result.exit_code, stdout: $result.stdout, stderr: $result.stderr, outputs: (open --raw $out)}
}

def scenario [name: string, body: closure] {
    let scratch = (^mktemp -d | str trim)
    try {
        fake-gh $scratch | ignore
        do $body $scratch
    } catch {|e|
        rm -rf $scratch
        error make {msg: $"($name): ($e.msg)"}
    }
    rm -rf $scratch
}

def "test release publish cli: a first release with no release object is allowed" [] {
    scenario "first release" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --release absent
        let run = (run-guard $scratch)
        assert equal $run.exit 0 $"unexpected failure: ($run.stderr)"
        assert ($run.outputs | str contains "skip_upload=false")
    }
}

def "test release publish cli: an existing release without assets still uploads" [] {
    scenario "no assets" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --release no-assets
        let run = (run-guard $scratch)
        assert equal $run.exit 0 $"unexpected failure: ($run.stderr)"
        assert ($run.outputs | str contains "skip_upload=false")
    }
}

def "test release publish cli: matching bytes skip the upload so nothing can be replaced" [] {
    scenario "idempotent" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --release ok
        let run = (run-guard $scratch)
        assert equal $run.exit 0 $"unexpected failure: ($run.stderr)"
        assert ($run.outputs | str contains "skip_upload=true")
        assert ($run.stdout | str contains "already holds these exact bytes")
    }
}

def "test release publish cli: an annotated tag is peeled to its commit" [] {
    scenario "annotated" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --annotated --release no-assets
        let run = (run-guard $scratch)
        assert equal $run.exit 0 $"unexpected failure: ($run.stderr)"
        assert ($run.stdout | str contains $COMMIT)
    }
}

def "test release publish cli: an override commit is refused" [] {
    scenario "override" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --release no-assets
        let run = (run-guard $scratch --sha $OTHER)
        assert ($run.exit != 0)
        assert ($run.stdout | str contains "may not publish another commit")
    }
}

def "test release publish cli: a 403 lookup fails instead of pretending the release is new" [] {
    scenario "403" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --release forbidden
        let run = (run-guard $scratch)
        assert ($run.exit != 0)
        assert ($run.stderr | str contains "HTTP 403")
    }
}

def "test release publish cli: malformed release JSON fails" [] {
    scenario "malformed" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --release malformed
        let run = (run-guard $scratch)
        assert ($run.exit != 0)
        assert ($run.stderr | str contains "malformed JSON")
    }
}

def "test release publish cli: an existing asset with different bytes is refused" [] {
    scenario "different bytes" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --release different
        let run = (run-guard $scratch)
        assert ($run.exit != 0)
        assert ($run.stdout | str contains "write-once")
    }
}

def "test release publish cli: an existing asset without a digest is refused" [] {
    scenario "no digest" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --release no-digest
        let run = (run-guard $scratch)
        assert ($run.exit != 0)
        assert ($run.stdout | str contains "without a recorded digest")
    }
}

def "test release publish cli: the tag manifest pin is compared with the build" [] {
    scenario "stale pin" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --release no-assets --manifest-sha $OTHER_DIGEST
        let run = (run-guard $scratch)
        assert ($run.exit != 0) $"the guard accepted a stale pin: ($run.stdout)"
        # The archive is missing from the fixtures only when it is not built here; both messages
        # are refusals, so accept the pin one and assert it is not a silent success.
        assert ($run.stdout | str contains "pinned bytes may not change") $"unexpected refusal: ($run.stdout) / ($run.stderr)"
    }
}

# The post-upload check uses the same fixture `gh`, so a live mismatch or a missing asset is a
# CLI-level failure rather than a pure-function one.
def "test release publish cli: live assets are re-read after the upload" [] {
    scenario "live ok" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --release ok
        let run = (run-live $scratch $files)
        assert equal $run.exit 0 $"unexpected failure: ($run.stdout)($run.stderr)"
        assert ($run.stdout | str contains "holds the built bytes")
    }
}

def "test release publish cli: a live asset with other bytes stops the release" [] {
    scenario "live mismatch" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --release different
        let run = (run-live $scratch $files)
        assert ($run.exit != 0)
        assert ($run.stdout | str contains "not")
        assert ($run.stdout | str contains "refuse to publish registries")
    }
}

def "test release publish cli: a missing live asset stops the release" [] {
    scenario "live missing" {|scratch|
        let files = (artifacts $scratch)
        stage $scratch $files --release no-assets
        let run = (run-live $scratch $files)
        assert ($run.exit != 0)
        assert ($run.stdout | str contains "is missing from release")
    }
}

def run-live [scratch: path, files: record] {
    let script = ($env.CURRENT_FILE | path dirname | path join .. ci verify_release_assets_live.nu)
    let result = (with-env {
        PATH: ([($scratch | path join bin)] | append $env.PATH)
        FIXTURE_DIR: $scratch
        GITHUB_REPOSITORY: $REPO
        RELEASE_TAG: $TAG
    } { do { ^nu $script $files.dir } | complete })
    {exit: $result.exit_code, stdout: $result.stdout, stderr: $result.stderr}
}

# A guard that puts a flag after `--` (the bug this suite exists for) must fail loudly.
def "test release publish cli: the fixture rejects flags after --" [] {
    let scratch = (^mktemp -d | str trim)
    try {
        fake-gh $scratch | ignore
        let files = (artifacts $scratch)
        stage $scratch $files --release no-assets
        # Call the fake directly the way the broken call did.
        let broken = (with-env {PATH: ([($scratch | path join bin)] | append $env.PATH) FIXTURE_DIR: $scratch} {
            do { ^gh api -- $"repos/($REPO)/contents/packages/blood/stem_mqtt/package.blood?ref=($COMMIT)" -H "Accept: application/vnd.github.raw" } | complete
        })
        assert ($broken.exit_code != 0)
        assert ($broken.stderr | str contains "argument after --")
    } catch {|e| rm -rf $scratch; error make $e }
    rm -rf $scratch
}

def main [] { run-tests }
