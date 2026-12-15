use std/assert
use runner.nu *
use ../ci/idroid_tests.nu [executables]

def "test idroid: keeps only test executables from cargo json" [] {
    let msgs = [
        '{"reason":"compiler-artifact","profile":{"test":true},"executable":"/t/a"}'
        '{"reason":"compiler-artifact","profile":{"test":false},"executable":null}'
        '{"reason":"build-finished","success":true}'
        'not json'
        '{"reason":"compiler-artifact","profile":{"test":true},"executable":"/t/b"}'
    ] | str join "\n"
    assert equal (executables $msgs) ["/t/a" "/t/b"]
}

def main [] { run-tests }
