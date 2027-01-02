use std/assert
use runner.nu run-tests
use ../ci/publish_blood_native.nu plan_asset

const REPO = "o/r"
const TAG = "blood-native-v1"
const ASSET = "libmqtt_blood_facade-linux-x64.tar.gz"
const CHECKSUM = "libmqtt_blood_facade-linux-x64.tar.gz.sha256"

# A fake `gh` with a mutable release state, so the upload/verify/publish flow is exercised for real:
# success, an existing asset, a lost race with the same bytes, and a lost race with other bytes.
const FAKE_GH = '#!/bin/sh
set -eu
state="$MOCK_DIR/state.json"
command -v jq >/dev/null || { echo "jq is needed for the mock" >&2; exit 2; }
[ -f "$state" ] || printf "%s" "{\"release\":null,\"published\":false,\"assets\":[]}" > "$state"
[ "$1" = api ] || { echo "unexpected gh: $*" >&2; exit 2; }
shift
method=GET; endpoint=""; content=""
while [ $# -gt 0 ]; do
  case "$1" in
    --method) shift; method=$1 ;;
    -H) shift ;;
    -f) shift; case "$1" in content=@*) content=${1#content=@} ;; esac ;;
    *) endpoint=$1 ;;
  esac
  shift
done
case "$method $endpoint" in
  "GET repos/o/r/git/ref/tags/blood-native-v1")
    printf "%s" "{\"object\":{\"sha\":\"$MOCK_COMMIT\",\"type\":\"commit\"}}" ;;
  "GET repos/o/r/releases/tags/blood-native-v1")
    if [ "$(jq -r .release "$state")" = "null" ]; then echo "gh: HTTP 404" >&2; exit 1; fi
    printf "%s" "{\"id\":7}" ;;
  "POST repos/o/r/releases")
    jq ".release = 7" "$state" > "$state.tmp" && mv "$state.tmp" "$state"
    printf "%s" "{\"id\":7}" ;;
  "GET repos/o/r/releases/7/assets")
    jq -c .assets "$state" ;;
  "POST repos/o/r/releases/7/assets?name="*)
    name=${endpoint##*name=}
    digest=$(sha256sum "$content" | cut -d" " -f1)
    if [ "$(jq --arg n "$name" "[.assets[] | select(.name == \$n)] | length" "$state")" != "0" ]; then
      echo "gh: Validation Failed (HTTP 422) already_exists" >&2; exit 1
    fi
    if [ "${MOCK_RACE:-none}" != "none" ] && [ ! -f "$MOCK_DIR/raced" ]; then
      touch "$MOCK_DIR/raced"
      other="1111111111111111111111111111111111111111111111111111111111111111"
      [ "$MOCK_RACE" = "same" ] && other=$digest
      jq --arg n "$name" --arg d "sha256:$other" ".assets += [{name: \$n, digest: \$d, state: \"uploaded\"}]" "$state" > "$state.tmp" && mv "$state.tmp" "$state"
      echo "gh: Validation Failed (HTTP 422) already_exists" >&2; exit 1
    fi
    jq --arg n "$name" --arg d "sha256:$digest" ".assets += [{name: \$n, digest: \$d, state: \"uploaded\"}]" "$state" > "$state.tmp" && mv "$state.tmp" "$state"
    printf "%s" "{}" ;;
  "PATCH repos/o/r/releases/7")
    jq ".published = true" "$state" > "$state.tmp" && mv "$state.tmp" "$state"
    printf "%s" "{}" ;;
  *) echo "no mock for $method $endpoint" >&2; exit 3 ;;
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

def run-publish [ctx: record, --execute, --race: string = "none", --dry] {
    let args = (["--tag" $TAG "--archive" $ctx.archive "--repo" $REPO "--public-url" $"file://($ctx.archive)"]
        | append (if $execute { ["--execute"] } else { [] }))
    let result = (with-env {
        PATH: ([$ctx.bin] | append $env.PATH)
        MOCK_DIR: $ctx.scratch
        MOCK_COMMIT: "0123456789abcdef0123456789abcdef01234567"
        MOCK_RACE: $race
        GITHUB_REPOSITORY: $REPO
    } { do { ^nu ($env.CURRENT_FILE | path dirname | path join .. ci publish_blood_native.nu) ...$args } | complete })
    let state_file = ($ctx.scratch | path join "state.json")
    let state = (if ($state_file | path exists) { open $state_file } else { {release: null, published: false, assets: []} })
    {exit: $result.exit_code, stdout: $result.stdout, stderr: $result.stderr, state: $state}
}

def "test publish native: a dry run writes nothing" [] {
    scenario {|ctx|
        let run = (run-publish $ctx)
        assert equal $run.exit 0 $run.stderr
        assert equal $run.state.release null
        assert ($run.stdout | str contains "no delete or clobber path exists")
    }
}

def "test publish native: a fresh publish uploads both assets, verifies and publishes" [] {
    scenario {|ctx|
        let run = (run-publish $ctx --execute)
        print $"DEBUG state: ($run.state | to json)"
        print $"DEBUG stdout: ($run.stdout)"
        assert equal $run.exit 0 $"stderr: ($run.stderr) state: ($run.state | to json)"
        assert equal $run.state.published true
        assert equal ($run.state.assets | length) 2
        assert equal (($run.state.assets | where name == $ASSET | get -o 0.name)) $ASSET
        assert equal (($run.state.assets | where name == $CHECKSUM | get -o 0.name)) $CHECKSUM
        assert ($run.stdout | str contains "serves")
    }
}

def "test publish native: identical assets are kept, never replaced" [] {
    scenario {|ctx|
        let run = (run-publish $ctx --execute)
        assert equal $run.exit 0 $run.stderr
        # Second run against the same release state: both assets already match.
        let again = (run-publish $ctx --execute)
        assert equal $again.exit 0 $"stderr: ($again.stderr)"
        assert equal ($again.state.assets | length) 2
        assert ($again.stdout | str contains "kept")
    }
}

def "test publish native: a lost race with other bytes fails" [] {
    scenario {|ctx|
        let run = (run-publish $ctx --execute --race different)
        assert ($run.exit != 0)
        assert ($run.stdout | str contains "created concurrently with other bytes")
        assert equal $run.state.published false
    }
}

def "test publish native: a lost race with the same bytes is accepted" [] {
    scenario {|ctx|
        let run = (run-publish $ctx --execute --race same)
        assert equal $run.exit 0 $"stderr: ($run.stderr)"
        assert equal $run.state.published true
    }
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

def main [] { run-tests }
