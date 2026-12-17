use std/assert
use ../ci/darling_tests.nu [test_executables summarize skip_args]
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

def main [] { run-tests }
