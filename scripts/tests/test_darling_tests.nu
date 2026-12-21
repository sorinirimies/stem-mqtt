use std/assert
use ../ci/darling_tests.nu [test_executables summarize skip_args binary_skipped run_one workspace_smoke_args]
use runner.nu run-tests

def artifact [exe: any, test: bool] {
    { reason: "compiler-artifact", profile: { test: $test }, executable: $exe } | to json -r
}

def "test darling tests: keeps only test artifacts with an executable" [] {
    let lines = [
        (artifact "/t/a" true)
        (artifact "/t/b" false)
        (artifact null true)
    ]
    assert equal (test_executables $lines) ["/t/a"]
}

def "test darling tests: ignores non-json and other reasons" [] {
    let other = { reason: "build-finished", success: true } | to json -r
    let lines = ["not json at all" $other (artifact "/t/a" true) ""]
    assert equal (test_executables $lines) ["/t/a"]
}

def "test darling tests: dedupes and sorts" [] {
    let lines = [
        (artifact "/t/c" true)
        (artifact "/t/a" true)
        (artifact "/t/c" true)
        (artifact "/t/b" true)
    ]
    assert equal (test_executables $lines) ["/t/a" "/t/b" "/t/c"]
}

def "test darling tests: empty input gives no executables" [] {
    assert equal (test_executables []) []
}

def "test darling tests: summarize counts passed and failed" [] {
    let results = [{ code: 0 } { code: 1 } { code: 0 } { code: 101 }]
    let s = summarize $results
    assert equal $s.passed 2
    assert equal $s.failed 2
}

def "test darling tests: summarize of nothing is zeros" [] {
    let s = summarize []
    assert equal $s.passed 0
    assert equal $s.failed 0
}

def "test darling tests: skip_args turns the skip file into libtest flags" [] {
    let f = (mktemp -t darling-skip-XXXX.toml)
    "[[skip]]\ntest = \"a\"\nwhy = \"x\"\n[[skip]]\ntest = \"b\"\nwhy = \"y\"\n" | save -f $f
    assert equal (skip_args $f) ["--skip" "a" "--skip" "b"]
    rm $f
}

def "test darling tests: skip_args of a missing file is empty" [] {
    assert equal (skip_args /nonexistent/skip.toml) []
}

def "test darling tests: the shipped skip file names every test with a reason" [] {
    let skips = (open ($env.FILE_PWD | path join ../ci/darling_skip.toml)).skip
    assert ($skips | all {|s| ($s.test | str length) > 0 and ($s.why | str length) > 0 })
}

def "test darling tests: binary_skipped matches crate and name, ignoring the hash" [] {
    let f = (mktemp -t darling-skip-XXXX.toml)
    "[[skip_binary]]\nname = \"broker\"\ncrate = \"stem-mqtt-client-blocking\"\nwhy = \"x\"\n" | save -f $f
    let base = "/w/target/x86_64-apple-darwin/debug/build"
    assert (binary_skipped $"($base)/stem-mqtt-client-blocking/b2ee8a125fc648f9/out/broker-b2ee8a125fc648f9" $f)
    assert (not (binary_skipped $"($base)/stem-mqtt-broker/aaaaaaaaaaaaaaaa/out/broker-aaaaaaaaaaaaaaaa" $f))
    assert (not (binary_skipped $"($base)/stem-mqtt-client-blocking/1003ad04a650ae24/out/tls-1003ad04a650ae24" $f))
    rm $f
}

def "test darling tests: the guest smoke command maps Cargo paths and rejects an unreadable workspace" [] {
    let scratch = (mktemp -d -t darling-workspace-XXXXXX)
    let workspace = ($scratch | path join 'guest space' workspace)
    let host = ($scratch | path join 'host space' workspace)
    mkdir $host
    'manifest' | save ($host | path join Cargo.toml)

    let args = workspace_smoke_args $workspace $host
    assert equal $args.0 shell
    # Run the same command as the guest shell, with a fixture instead of SystemRoot.
    let command = $args | skip 2
    let result = (^sh ...$command | complete)
    let repeated = (^sh ...$command | complete)
    let mapped = (open --raw ($workspace | path join Cargo.toml))
    rm ($host | path join Cargo.toml)
    let missing = (^sh ...$command | complete)
    rm -rf $scratch

    assert equal $result.exit_code 0
    assert equal $repeated.exit_code 0
    assert equal $mapped manifest
    assert equal $missing.exit_code 1
    assert ($missing.stderr | str contains 'workspace mapping is not readable')
}

# A fake `darling`: a launcher that spawns a child outliving it and holding the output pipe.
def fake_launcher [] {
    let f = (mktemp -t fake-darling-XXXX)
    "#!/bin/sh\ncase \"$1\" in hang) (sleep 300 &); sleep 300 ;; ok) echo fine; exit 0 ;; bad) echo boom >&2; exit 3 ;; esac\n" | save -f $f
    chmod +x $f
    $f
}

def "test darling tests: run_one returns the exit code and output" [] {
    let l = fake_launcher
    let ok = run_one ok [] 1 5 --launcher $l
    assert equal $ok.exit_code 0
    assert ($ok.stdout | str contains "fine")
    let bad = run_one bad [] 1 5 --launcher $l
    assert equal $bad.exit_code 3
    assert ($bad.stderr | str contains "boom")
    rm $l
}

def "test darling tests: run_one kills a hung launcher and its children, no 24 minute hang" [] {
    let l = fake_launcher
    let t = date now
    let r = run_one hang [] 1 2 --launcher $l
    assert equal $r.exit_code 124
    assert (((date now) - $t) < 20sec)
    rm $l
}

# A launcher can exit while a guest child remains alive in the same process group.
# Such a child can interfere with the next attempt even though run_one has returned.
def "test darling tests: completed launcher does not leave children for the next run" [] {
    let scratch = (mktemp -d -t darling-child-XXXXXX)
    let launcher = ($scratch | path join launcher)
    '#!/bin/sh
(sleep 3; touch "$1") &
case "$1" in */failure) exit 3 ;; *) exit 0 ;; esac
' | save -f $launcher
    chmod +x $launcher
    let success_marker = ($scratch | path join success)
    let failure_marker = ($scratch | path join failure)
    let success = run_one $success_marker [] 1 5 --launcher $launcher
    let failure = run_one $failure_marker [] 1 5 --launcher $launcher
    sleep 4sec
    let success_leaked = ($success_marker | path exists)
    let failure_leaked = ($failure_marker | path exists)
    rm -rf $scratch
    assert equal $success.exit_code 0
    assert equal $failure.exit_code 3
    assert (not $success_leaked) "successful launcher child survived into the next test run"
    assert (not $failure_leaked) "failed launcher child survived into the next retry"
}

def main [] { run-tests }
