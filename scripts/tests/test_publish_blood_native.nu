use std/assert
use runner.nu run-tests
use ../ci/publish_blood_native.nu [plan_asset pick_release sidecar tag_commit]

const REPO = "o/r"
const TAG = "blood-native-v1"
const ASSET = "libmqtt_blood_facade-linux-x64.tar.gz"
const CHECKSUM = "libmqtt_blood_facade-linux-x64.tar.gz.sha256"
const COMMIT = "0123456789abcdef0123456789abcdef01234567"

# A strict `gh api` stand-in with mutable release state. It refuses the three shapes the previous
# version used: a header after `--`, `-f content=@file` instead of the raw upload endpoint, and
# `-f draft=` instead of the typed `-F draft=`.
const FAKE_GH = '#!/bin/sh
set -eu
state="$MOCK_DIR/state.json"
command -v jq >/dev/null || { echo "jq is needed for the mock" >&2; exit 2; }
[ -f "$state" ] || printf "%s" "{\"releases\":[]}" > "$state"
[ "$1" = api ] || { echo "unexpected gh: $*" >&2; exit 2; }
shift
method=GET; endpoint=""; host="github.com"; input=""; content_type=""; fields=""; after=0
while [ $# -gt 0 ]; do
  if [ "$after" = "1" ]; then
    if [ -n "$endpoint" ]; then echo "argument after --: $1" >&2; exit 2; fi
    endpoint=$1
  else
    case "$1" in
      --) after=1 ;;
      --method) shift; method=$1 ;;
      --hostname) shift; host=$1 ;;
      --input) shift; input=$1 ;;
      -H) shift; case "$1" in Content-Type:*) content_type=${1#Content-Type: } ;; esac ;;
      -f) shift; fields="$fields F:$1" ;;
      -F) shift; fields="$fields F2:$1" ;;
      -*) echo "unknown flag: $1" >&2; exit 2 ;;
      *) endpoint=$1 ;;
    esac
  fi
  shift
done
case "$fields" in *F:content=@*) echo "content must be uploaded with --input" >&2; exit 2 ;; esac
case "$fields" in *F:draft=*) echo "draft must be typed with -F" >&2; exit 2 ;; esac
digest_of() { sha256sum "$1" | cut -d" " -f1; }
add_asset() {
  jq --argjson id "$1" --arg n "$2" --arg d "sha256:$3" ".releases |= map(if .id == \$id then .assets += [{name: \$n, digest: \$d, state: \"uploaded\"}] else . end)" "$state" > "$state.tmp" && mv "$state.tmp" "$state"
}
case "$method $endpoint" in
  "GET repos/o/r/git/ref/tags/blood-native-v1")
    printf "%s" "{\"object\":{\"sha\":\"t0\",\"type\":\"tag\"}}" ;;
  "GET repos/o/r/git/tags/t0")
    printf "%s" "{\"object\":{\"sha\":\"$MOCK_COMMIT\",\"type\":\"commit\"}}" ;;
  "GET repos/o/r/releases?per_page=100")
    jq -c "[.releases[] | {id: .id, tag_name: .tag_name, draft: .draft}]" "$state" ;;
  "POST repos/o/r/releases")
    case "$fields" in *F2:draft=true*) ;; *) echo "create needs -F draft=true" >&2; exit 2 ;; esac
    if [ "$(jq ".releases | length" "$state")" = "0" ]; then
      jq ".releases += [{id: 7, tag_name: \"blood-native-v1\", draft: true, upload_url: \"https://uploads.github.com/repos/o/r/releases/7/assets{?name,label}\", assets: []}]" "$state" > "$state.tmp" && mv "$state.tmp" "$state"
      printf "%s" "{\"id\":7}"
    else
      echo "gh: Validation Failed (HTTP 422) already_exists" >&2; exit 1
    fi ;;
  "GET repos/o/r/releases/7")
    jq -c ".releases[] | select(.id == 7) | {id: .id, draft: .draft, upload_url: .upload_url}" "$state" ;;
  "PATCH repos/o/r/releases/7")
    case "$fields" in *F2:draft=false*) ;; *) echo "publish needs -F draft=false" >&2; exit 2 ;; esac
    jq ".releases |= map(if .id == 7 then .draft = false else . end)" "$state" > "$state.tmp" && mv "$state.tmp" "$state"
    printf "%s" "{}" ;;
  "GET repos/o/r/releases/7/assets")
    jq -c ".releases[] | select(.id == 7) | .assets" "$state" ;;
  "POST https://uploads.github.com/repos/o/r/releases/7/assets?name="*)
    [ "$host" = "uploads.github.com" ] || { echo "upload needs --hostname uploads.github.com, got $host" >&2; exit 2; }
    [ "$content_type" = "application/octet-stream" ] || { echo "upload needs Content-Type: application/octet-stream" >&2; exit 2; }
    [ -n "$input" ] || { echo "upload needs --input" >&2; exit 2; }
    name=${endpoint##*name=}
    if [ "$(jq --arg n "$name" "[.releases[] | select(.id == 7) | .assets[] | select(.name == \$n)] | length" "$state")" != "0" ]; then
      echo "gh: Validation Failed (HTTP 422) already_exists" >&2; exit 1
    fi
    if [ "${MOCK_RACE:-none}" != "none" ] && [ ! -f "$MOCK_DIR/raced" ]; then
      touch "$MOCK_DIR/raced"
      other="1111111111111111111111111111111111111111111111111111111111111111"
      [ "$MOCK_RACE" = "same" ] && other=$(digest_of "$input")
      add_asset 7 "$name" "$other"
      echo "gh: Validation Failed (HTTP 422) already_exists" >&2; exit 1
    fi
    add_asset 7 "$name" "$(digest_of "$input")"
    printf "%s" "{\"name\":\"$name\"}" ;;
  *) echo "no mock for $method $endpoint (host $host)" >&2; exit 3 ;;
esac
'

def scenario [body: closure] {
    let scratch = (^mktemp -d | str trim)
    try {
        let bin = ($scratch | path join "bin")
        mkdir $bin
        $FAKE_GH | save --force ($bin | path join gh)
        chmod +x ($bin | path join gh)
        let archive = ($scratch | path join $ASSET)
        "archive-bytes" | save --force $archive
        do $body {scratch: $scratch, bin: $bin, archive: $archive}
    } catch {|e|
        rm -rf $scratch
        error make {msg: $e.msg}
    }
    rm -rf $scratch
}

def run-publish [ctx: record, --execute, --race: string = "none", --source-sha: string = $COMMIT] {
    let args = (["--tag" $TAG "--archive" $ctx.archive "--repo" $REPO "--source-sha" $source_sha
        "--public-url" $"file://($ctx.archive)"]
        | append (if $execute { ["--execute"] } else { [] }))
    let result = (with-env {
        PATH: ([$ctx.bin] | append $env.PATH)
        MOCK_DIR: $ctx.scratch
        MOCK_COMMIT: $COMMIT
        MOCK_RACE: $race
        GITHUB_REPOSITORY: $REPO
    } { do { ^nu ($env.CURRENT_FILE | path dirname | path join .. ci publish_blood_native.nu) ...$args } | complete })
    let state_file = ($ctx.scratch | path join "state.json")
    let state = (if ($state_file | path exists) { open $state_file } else { {releases: []} })
    {exit: $result.exit_code, stdout: $result.stdout, stderr: $result.stderr, state: $state}
}

def "test publish native: a dry run writes nothing" [] {
    scenario {|ctx|
        let run = (run-publish $ctx)
        assert equal $run.exit 0 $run.stderr
        assert equal ($run.state.releases | length) 0
        assert (not ($ctx.scratch | path join $CHECKSUM | path exists))
        assert ($run.stdout | str contains "no delete or clobber path exists")
    }
}

def "test publish native: a fresh publish creates a draft, uploads by upload_url and publishes" [] {
    scenario {|ctx|
        let run = (run-publish $ctx --execute)
        assert equal $run.exit 0 $"stderr: ($run.stderr)"
        let release = ($run.state.releases | first)
        assert equal $release.draft false
        assert equal ($release.assets | length) 2
        assert equal (($release.assets | where name == $ASSET | get -o 0.name)) $ASSET
        assert equal (($release.assets | where name == $CHECKSUM | get -o 0.name)) $CHECKSUM
        assert ($run.stdout | str contains "serves")
    }
}

def "test publish native: an interrupted draft is resumed by id, not recreated" [] {
    scenario {|ctx|
        let first = (run-publish $ctx --execute)
        assert equal $first.exit 0 $first.stderr
        # Simulate an interruption after the draft was created: same release, back to draft, no assets.
        let state_file = ($ctx.scratch | path join "state.json")
        {releases: [{id: 7, tag_name: $TAG, draft: true, upload_url: "https://uploads.github.com/repos/o/r/releases/7/assets{?name,label}", assets: []}]}
            | save --force $state_file
        let run = (run-publish $ctx --execute)
        assert equal $run.exit 0 $"stderr: ($run.stderr)"
        let release = ($run.state.releases | first)
        assert equal $release.draft false
        assert equal ($release.assets | length) 2
        assert equal (($release.assets | where name == $ASSET | get -o 0.name)) $ASSET
        assert equal (($release.assets | where name == $CHECKSUM | get -o 0.name)) $CHECKSUM
        assert ($run.stdout | str contains "serves")
    }
}


def "test publish native: an already published release with matching bytes does nothing" [] {
    scenario {|ctx|
        let first = (run-publish $ctx --execute)
        assert equal $first.exit 0 $first.stderr
        let again = (run-publish $ctx --execute)
        assert equal $again.exit 0 $"stderr: ($again.stderr)"
        assert ($again.stdout | str contains "already published with these exact bytes")
        assert equal ($again.state.releases | first | get assets | length) 2
    }
}

def "test publish native: a lost race with other bytes fails and leaves the draft unpublished" [] {
    scenario {|ctx|
        let run = (run-publish $ctx --execute --race different)
        assert ($run.exit != 0)
        assert ($run.stdout | str contains "created concurrently with other bytes")
        assert equal ($run.state.releases | first | get draft) true
    }
}

def "test publish native: a lost race with the same bytes is accepted" [] {
    scenario {|ctx|
        let run = (run-publish $ctx --execute --race same)
        assert equal $run.exit 0 $"stderr: ($run.stderr)"
        assert equal ($run.state.releases | first | get draft) false
    }
}

def "test publish native: a tag that does not point at the source commit is refused" [] {
    scenario {|ctx|
        let run = (run-publish $ctx --execute --source-sha "ffffffffffffffffffffffffffffffffffffffff")
        assert ($run.exit != 0)
        assert ($run.stdout | str contains "publish the archive from the tagged commit")
        assert equal ($run.state.releases | length) 0
    }
}

def "test publish native: --source-sha is required" [] {
    scenario {|ctx|
        let args = ["--tag" $TAG "--archive" $ctx.archive "--repo" $REPO]
        let result = (with-env {PATH: ([$ctx.bin] | append $env.PATH) MOCK_DIR: $ctx.scratch} {
            do { ^nu ($env.CURRENT_FILE | path dirname | path join .. ci publish_blood_native.nu) ...$args } | complete
        })
        assert ($result.exit_code != 0)
        assert ($result.stderr | str contains "--source-sha")
    }
}

def "test publish native: the sidecar uses the format sha256sum -c accepts" [] {
    let text = (sidecar $ASSET "abc")
    assert equal $text "abc  libmqtt_blood_facade-linux-x64.tar.gz\n"
}

def "test publish native: an asset still uploading is refused" [] {
    let plan = (plan_asset $ASSET "aa" [{name: $ASSET, digest: "sha256:aa", state: "starter"}])
    assert equal $plan.action "error"
    assert ($plan.reason | str contains "state starter")
}

def "test publish native: an asset without a digest is refused" [] {
    let plan = (plan_asset $ASSET "aa" [{name: $ASSET, digest: "", state: "uploaded"}])
    assert equal $plan.action "error"
    assert ($plan.reason | str contains "no recorded digest")
}

def "test publish native: two assets with one name are refused" [] {
    let plan = (plan_asset $ASSET "aa" [
        {name: $ASSET, digest: "sha256:aa", state: "uploaded"}
        {name: $ASSET, digest: "sha256:bb", state: "uploaded"}
    ])
    assert equal $plan.action "error"
    assert ($plan.reason | str contains "appears 2 times")
}

def "test publish native: a mismatched existing asset is refused before any write" [] {
    let plan = (plan_asset $ASSET "aa" [{name: $ASSET, digest: "sha256:bb", state: "uploaded"}])
    assert equal $plan.action "error"
    assert ($plan.reason | str contains "write-once")
}

def "test publish native: drafts are found by listing releases" [] {
    let releases = [
        {id: 1, tag_name: "v1", draft: false}
        {id: 2, tag_name: $TAG, draft: true}
    ]
    assert equal (pick_release $TAG $releases).id 2
    assert equal (pick_release "missing" $releases) null
}

# The no-write path must still prove the public URL: a previous run can have published the draft
# and then failed this check.
def "test publish native: an idempotent execute re-checks the public URL" [] {
    scenario {|ctx|
        let first = (run-publish $ctx --execute)
        assert equal $first.exit 0 $first.stderr
        # Point the verification at a file that does not exist: the no-op path must still fail.
        let missing = ($ctx.scratch | path join "not-published.tar.gz")
        let args = ["--tag" $TAG "--archive" $ctx.archive "--repo" $REPO "--source-sha" $COMMIT
            "--public-url" $"file://($missing)" "--execute"]
        let run = (with-env {
            PATH: ([$ctx.bin] | append $env.PATH)
            MOCK_DIR: $ctx.scratch
            MOCK_COMMIT: $COMMIT
            MOCK_RACE: "none"
            GITHUB_REPOSITORY: $REPO
        } { do { ^nu ($env.CURRENT_FILE | path dirname | path join .. ci publish_blood_native.nu) ...$args } | complete })
        assert ($run.exit_code != 0)
        assert ($run.stderr | str contains "not downloadable yet")
    }
}

def "test publish native: an idempotent dry run does not touch the network" [] {
    scenario {|ctx|
        let first = (run-publish $ctx --execute)
        assert equal $first.exit 0 $first.stderr
        let missing = ($ctx.scratch | path join "not-published.tar.gz")
        let args = ["--tag" $TAG "--archive" $ctx.archive "--repo" $REPO "--source-sha" $COMMIT
            "--public-url" $"file://($missing)"]
        let run = (with-env {
            PATH: ([$ctx.bin] | append $env.PATH)
            MOCK_DIR: $ctx.scratch
            MOCK_COMMIT: $COMMIT
            GITHUB_REPOSITORY: $REPO
        } { do { ^nu ($env.CURRENT_FILE | path dirname | path join .. ci publish_blood_native.nu) ...$args } | complete })
        assert equal $run.exit_code 0 $run.stderr
        assert ($run.stdout | str contains "nothing to upload")
    }
}

# A dry run must never rewrite a sidecar, even when its format is wrong.
def "test publish native: a dry run reports a bad sidecar without rewriting it" [] {
    scenario {|ctx|
        let sidecar_file = ($ctx.scratch | path join $CHECKSUM)
        "libmqtt_blood_facade-linux-x64.tar.gz  deadbeef\n" | save --force $sidecar_file
        let before = (open --raw $sidecar_file)
        let run = (run-publish $ctx)
        assert equal $run.exit 0 $run.stderr
        assert ($run.stdout | str contains "would rewrite")
        assert equal (open --raw $sidecar_file) $before
    }
}

# …but an execute rewrites it into the format `sha256sum -c` accepts.
def "test publish native: an execute fixes a bad sidecar" [] {
    scenario {|ctx|
        let sidecar_file = ($ctx.scratch | path join $CHECKSUM)
        "libmqtt_blood_facade-linux-x64.tar.gz  deadbeef\n" | save --force $sidecar_file
        let run = (run-publish $ctx --execute)
        assert equal $run.exit 0 $run.stderr
        let expected_sha = (sha256sum $ctx.archive | split row " " | first)
        assert equal (open --raw $sidecar_file) $"($expected_sha)  ($ASSET)\n"
    }
}

def main [] { run-tests }
