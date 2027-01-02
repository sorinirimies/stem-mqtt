use std/assert
use ../ci/darling_tests.nu [test_executables summarize skip_args binary_skipped run_one isolate_tests single_attempt_isolation run_isolated workspace_smoke_args run_with_diagnostics]
use ../ci/darling_update.nu observed_results
use runner.nu run-tests

def "test darling diagnostics: retains progress and propagates runner failure" [] {
    let dir = (mktemp -d -t darling-live-XXXXXX)
    let result = (run_with_diagnostics $dir ...[bash '-c' 'echo started; echo failure >&2; exit 23'] | complete)
    assert equal $result.exit_code 23
    assert equal ($result.stdout | str trim) "started"
    assert equal (open --raw ($dir | path join results.log) | str trim) "started"
    assert equal (open --raw ($dir | path join results-errors.log) | str trim) "failure"
    rm -r $dir
}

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

def "test darling tests: only the observed flaky suites use isolation" [] {
    let base = '/w/target/x86_64-apple-darwin/debug/build'
    assert (isolate_tests $"($base)/stem-mqtt-broker/0123456789abcdef/out/wire-0123456789abcdef")
    assert (isolate_tests $"($base)/stem-mqtt-broker/0123456789abcdef/out/integration-0123456789abcdef")
    assert (isolate_tests $"($base)/stem-mqtt-client/0123456789abcdef/out/mqtt_client-0123456789abcdef")
    assert (isolate_tests $"($base)/stem-mqtt-client-blocking/0123456789abcdef/out/mqtt_client_blocking-0123456789abcdef")
    assert (isolate_tests $"($base)/stem-mqtt-client-blocking/0123456789abcdef/out/tls-0123456789abcdef")
    assert (isolate_tests $"($base)/stem-mqtt-client/0123456789abcdef/out/robustness_auth-0123456789abcdef")
    assert (not (isolate_tests $"($base)/stem-mqtt-broker/0123456789abcdef/out/tls-0123456789abcdef"))
    assert (not (isolate_tests $"($base)/stem-mqtt-broker/0123456789abcdef/out/mqtt_client-0123456789abcdef"))
    assert (not (isolate_tests $"($base)/stem-mqtt-client/0123456789abcdef/out/integration-0123456789abcdef"))
    assert (not (isolate_tests $"($base)/stem-mqtt-client/0123456789abcdef/out/robustness_exchange-0123456789abcdef"))
    assert (single_attempt_isolation $"($base)/stem-mqtt-broker/0123456789abcdef/out/integration-0123456789abcdef")
    assert (single_attempt_isolation $"($base)/stem-mqtt-client/0123456789abcdef/out/mqtt_client-0123456789abcdef")
    assert (not (single_attempt_isolation $"($base)/stem-mqtt-broker/0123456789abcdef/out/wire-0123456789abcdef"))
    assert (not (single_attempt_isolation $"($base)/stem-mqtt-client/0123456789abcdef/out/robustness_auth-0123456789abcdef"))
}

# Use an actual native libtest fixture to exercise discovery, exact selection,
# skip propagation, final-attempt output, and independent process failures.
def "test darling tests: isolated execution runs each discovered libtest case" [] {
    let dir = (mktemp -d -t darling-isolate-XXXXXX)
    let source = $dir | path join fixture.rs
    let exe = $dir | path join fixture
    "#[test] fn alpha() {}\n#[test] fn beta() {}\n" | save $source
    ^rustc --test $source -o $exe
    assert equal $env.LAST_EXIT_CODE 0
    let all = run_isolated $exe [] 1 5 1 --launcher /usr/bin/env
    let filtered = run_isolated $exe [--skip beta] 1 5 1 --launcher /usr/bin/env
    rm -rf $dir
    assert equal $all.exit_code 0
    assert ($all.stdout | str contains 'discovered 2 tests')
    assert ($all.observed | str contains 'test alpha ... ok')
    assert ($all.observed | str contains 'test beta ... ok')
    assert equal $filtered.exit_code 0
    assert ($filtered.stdout | str contains 'discovered 1 tests')
    assert ($filtered.observed | str contains 'test alpha ... ok')
    assert (not ($filtered.observed | str contains 'test beta ... ok'))
}

def "test darling tests: isolated execution reports a failed test and continues" [] {
    let dir = (mktemp -d -t darling-isolate-fail-XXXXXX)
    let source = $dir | path join fixture.rs
    let exe = $dir | path join fixture
    "#[test] fn alpha() { panic!(\"intentional\"); }\n#[test] fn beta() {}\n" | save $source
    ^rustc --test $source -o $exe
    assert equal $env.LAST_EXIT_CODE 0
    let result = run_isolated $exe [] 1 5 1 --launcher /usr/bin/env
    rm -rf $dir
    assert equal $result.exit_code 1
    assert ($result.stdout | str contains 'FAIL alpha')
    assert ($result.stdout | str contains 'PASS beta')
    assert ($result.stderr | str contains 'intentional')
    assert ($result.observed | str contains 'test alpha ... FAILED')
    assert ($result.observed | str contains 'test beta ... ok')
}

def "test darling tests: ci runner selects isolation and reports failure to updater" [] {
    let dir = (mktemp -d -t darling-isolate-cli-XXXXXX)
    let bins = $dir | path join bin
    mkdir $bins
    let source = $dir | path join fixture.rs
    let fixture = $dir | path join fixture
    let darling = $bins | path join darling
    "#[test] fn alpha() { panic!(\"intentional\"); }\n#[test] fn beta() {}\n" | save $source
    ^rustc --test $source -o $fixture
    assert equal $env.LAST_EXIT_CODE 0
    '#!/bin/sh
exec "$@"
' | save $darling
    chmod +x $darling
    let script = $env.FILE_PWD | path join ../ci/darling_tests.nu
    for suite in [
        {crate: stem-mqtt-client, name: robustness_auth}
        {crate: stem-mqtt-client, name: mqtt_client}
        {crate: stem-mqtt-broker, name: integration}
    ] {
        let target = $dir | path join $suite.crate 0123456789abcdef out
        mkdir $target
        let exe = $target | path join $"($suite.name)-0123456789abcdef"
        cp $fixture $exe
        let result = (with-env {PATH: ($env.PATH | prepend $bins)} {
            ^nu $script run $exe --no-skips --show-output --attempts 1 --timeout-secs 5 | complete
        })
        let observed = observed_results $result.stdout
        assert equal $result.exit_code 1
        assert ($result.stdout | str contains 'discovered 2 tests for isolated execution')
        assert equal (($observed.binaries | where code == 1) | length) 1
        assert equal (($observed.tests | where name == alpha | where status == FAILED) | length) 1
        assert equal (($observed.tests | where name == beta | where status == ok) | length) 1
    }
    rm -rf $dir
}

# A first-attempt failure must not be hidden by per-case retries in either
# newly isolated suite, even when the caller passes the existing retry limit.
def "test darling tests: newly isolated suites fail on the first failure" [] {
    let dir = (mktemp -d -t darling-isolate-strict-XXXXXX)
    let bins = $dir | path join bin
    mkdir $bins
    let darling = $bins | path join darling
    '#!/bin/sh
exec "$@"
' | save $darling
    chmod +x $darling
    let script = $env.FILE_PWD | path join ../ci/darling_tests.nu
    for suite in [{crate: stem-mqtt-client, name: mqtt_client} {crate: stem-mqtt-broker, name: integration}] {
        let target = $dir | path join $suite.crate 0123456789abcdef out
        mkdir $target
        let exe = $target | path join $"($suite.name)-0123456789abcdef"
        '#!/bin/sh
base=$(dirname "$0")
case " $* " in
  *" --list "*) printf "alpha: test\n\n1 test, 0 benchmarks\n" ;;
  *)
    if [ ! -e "$base/attempted" ]; then touch "$base/attempted"; echo "first failure" >&2; exit 1; fi
    printf "running 1 test\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;\n" ;;
esac
' | save $exe
        chmod +x $exe
        let result = (with-env {PATH: ($env.PATH | prepend $bins)} {
            ^nu $script run $exe --no-skips --attempts 3 --timeout-secs 5 | complete
        })
        assert equal $result.exit_code 1
        assert ($result.stdout | str contains 'FAIL alpha after 1 attempts')
        assert ($result.stderr | str contains 'first failure')
    }
    rm -rf $dir
}

def "test darling tests: isolated retries are visible and keep final results" [] {
    let dir = (mktemp -d -t darling-isolate-retry-XXXXXX)
    let exe = $dir | path join fixture
    '#!/bin/sh
base=$(dirname "$0")
case " $* " in
  *" --list "*)
    if [ ! -e "$base/listed" ]; then touch "$base/listed"; echo "discovery failed" >&2; exit 1; fi
    printf "good: test\n\n1 test, 0 benchmarks\n" ;;
  *)
    if [ ! -e "$base/attempted" ]; then touch "$base/attempted"; echo "test failed" >&2; exit 1; fi
    printf "running 1 test\ntest good ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;\n" ;;
esac
' | save $exe
    chmod +x $exe
    let result = run_isolated $exe [] 1 5 2 --launcher /usr/bin/env
    rm -rf $dir
    assert equal $result.exit_code 0
    assert ($result.stdout | str contains 'discovery needed 2 attempts')
    assert ($result.stdout | str contains 'good needed 2 attempts')
    assert ($result.stderr | str contains 'discovery failed')
    assert ($result.stderr | str contains 'test failed')
    assert ($result.observed | str contains 'test good ... ok')
}

def "test darling tests: isolated execution fails on empty discovery and zero selected" [] {
    let dir = (mktemp -d -t darling-isolate-empty-XXXXXX)
    let exe = $dir | path join fixture
    '#!/bin/sh
case " $* " in *" --list "*) printf "missing: test\n\n1 test, 0 benchmarks\n" ;; *) printf "running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored;\n" ;; esac
' | save $exe
    chmod +x $exe
    let zero = run_isolated $exe [] 1 5 1 --launcher /usr/bin/env
    '#!/bin/sh
case " $* " in *" --list "*) printf "missing: test\n\n1 test, 0 benchmarks\n" ;; *) printf "running 1 test\ntest result: ok. 0 passed; 0 failed; 1 ignored;\n" ;; esac
' | save -f $exe
    let ignored = run_isolated $exe [] 1 5 1 --launcher /usr/bin/env
    '#!/bin/sh
echo "0 tests, 0 benchmarks"
' | save -f $exe
    let empty = run_isolated $exe [] 1 5 1 --launcher /usr/bin/env
    '#!/bin/sh
printf "duplicate: test\nduplicate: test\n\n2 tests, 0 benchmarks\n"
' | save -f $exe
    let duplicate = run_isolated $exe [] 1 5 1 --launcher /usr/bin/env
    '#!/bin/sh
printf "only: test\n\n2 tests, 0 benchmarks\n"
' | save -f $exe
    let incomplete = run_isolated $exe [] 1 5 1 --launcher /usr/bin/env
    rm -rf $dir
    assert equal $zero.exit_code 1
    assert ($zero.stderr | str contains '0 passed')
    assert equal $ignored.exit_code 1
    assert ($ignored.stderr | str contains '1 ignored')
    assert equal $empty.exit_code 1
    assert ($empty.stderr | str contains 'empty, duplicate, or incomplete test listing')
    assert equal $duplicate.exit_code 1
    assert ($duplicate.stderr | str contains 'empty, duplicate, or incomplete test listing')
    assert equal $incomplete.exit_code 1
    assert ($incomplete.stderr | str contains 'empty, duplicate, or incomplete test listing')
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
