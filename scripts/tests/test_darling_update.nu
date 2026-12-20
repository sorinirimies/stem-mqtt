#!/usr/bin/env nu
use std/assert
use runner.nu *
use ../ci/darling_update.nu [parse_pins rewrite_pins status_rows strict_failure check_exit table_text repo_nu zig_latest observed_results verification_summary]

def fixture [] { open --raw ($env.FILE_PWD | path join fixtures darling.Dockerfile) }

def "test updater: shipped Dockerfile parses and agrees with the CI Nushell pin" [] {
    let root = $env.FILE_PWD | path join ../..
    let pins = parse_pins (open --raw ($root | path join scripts ci darling Dockerfile))
    let workflow = open ($root | path join .github workflows ci.yml)
    assert equal $pins.nushell.version (repo_nu $workflow)
}
def "test updater: Docker build downloads the pinned Darling asset without release API metadata" [] {
    let dockerfile = open --raw ($env.FILE_PWD | path join ../../scripts/ci/darling/Dockerfile)
    let download = $dockerfile | lines | where {|line| $line | str contains ' -o /tmp/debs.zip' } | first
    assert ($download =~ '^RUN curl .* https://github\.com/darlinghq/darling/releases/download/v[^/\s]+/debs_[^/\s]+\.zip -o /tmp/debs\.zip')
    assert not ($dockerfile | str contains 'api.github.com/repos/darlinghq/darling/releases')
    assert ($dockerfile | str contains "  /tmp/debs.zip' | sha256sum -c -")
}

def latest [] { {darling: {version: v0.1.20260608}, zig: {version: '0.14.1'}, nushell: {version: '0.116.1'}, cargo-zigbuild: {version: '0.25.0'}, rust: {version: '1.100.1'}} }

def "test updater: parses all pins and hashes" [] {
    let p = parse_pins (fixture)
    assert equal $p.darling.version 'v0.1.20260608'
    assert equal $p.darling.url 'https://github.com/darlinghq/darling/releases/download/v0.1.20260608/debs_20260608.zip'
    assert equal $p.zig.version '0.14.1'
    assert equal $p.nushell.version '0.116.1'
    assert equal $p.rust.version '1.100.1'
    assert equal $p.cargo-zigbuild.version '0.25.0'
    assert equal ($p.zig.sha256 | str length) 64
    assert equal ($p.darling.sha256 | str length) 64
    assert equal ($p.nushell.sha256 | str length) 64
}
def "test updater: malformed or inconsistent pins fail closed" [] {
    assert error { parse_pins ((fixture) | str replace 'download/0.14.1/' 'download/0.15.0/') }
    assert error { parse_pins ((fixture) | str replace "--default-toolchain 1.100.1" "--default-toolchain stable") }
    assert error { parse_pins ((fixture) | str replace '27469ef3932da2e91dd7fb34b70e3628a3e54b7af9fb5480051f44af35eca1fd' 'bad') }
}
def "test updater: rewrite all pins, then idempotent" [] {
    let updates = {darling: {version: 'v0.1.3', url: 'https://github.com/darlinghq/darling/releases/download/v0.1.3/debs_noble_amd64.zip', sha256: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'}, zig: {version: '0.15.2', sha256: 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'}, nushell: {version: '0.117.0', sha256: 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'}, cargo-zigbuild: {version: '0.25.1'}, rust: {version: '1.101.0'}}
    let out = rewrite_pins (fixture) $updates
    assert equal (parse_pins $out) $updates
    assert ($out | str contains '/tmp/nu-0.117.0-x86_64-unknown-linux-musl/nu')
    assert equal (rewrite_pins $out $updates) $out
    assert equal (rewrite_pins (fixture) {}) (fixture)
}
def "test updater: reject missing hash and partial rewrite" [] {
    assert error { rewrite_pins (fixture) {zig: {version: '1.2.3', sha256: 'bad'}} }
    assert error { rewrite_pins (fixture) {wat: {version: '1'}} }
    let bad_darling = {version: 'v0.1.3', url: 'https://github.com/darlinghq/darling/releases/download/v0.1.4/debs_noble.zip', sha256: ('a' | fill -w 64 -c a)}
    assert error { rewrite_pins (fixture) {darling: $bad_darling} }
    let old_style = (fixture) | str replace 'zig-x86_64-linux-0.14.1.tar.xz' 'zig-0.14.1-x86_64-linux.tar.xz'
    assert error { rewrite_pins $old_style {zig: {version: '0.15.0', sha256: 'dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd'}} }
}
def "test updater: status, strict logic and error isolation" [] {
    let p = parse_pins (fixture)
    let current = status_rows $p (latest) '0.116.1'
    assert equal ($current | get status) [current current current current current]
    assert not (strict_failure $current)
    assert equal (check_exit $current --strict) 0
    let mixed = (latest) | update zig {version: '0.15.0'} | update rust {error: 'offline'} | update nushell {version: '0.117.0'}
    let rows = status_rows $p $mixed '0.116.1'
    assert equal ($rows | get status) [current outdated 'outdated (repo pinned)' current error]
    assert (strict_failure $rows)
    assert equal (check_exit $rows) 0
    assert equal (check_exit $rows --strict) 1
    assert ((table_text $rows) | str contains '| zig | 0.14.1 | 0.15.0 | outdated |')
    let mismatch = status_rows $p (latest) '0.117.0'
    assert equal ($mismatch | where tool == nushell | get 0.status) 'mismatch (repo pin)'
    assert (strict_failure $mismatch)
}
def "test updater: Zig chooses the newest stable release with an archive and hash" [] {
    let good = {tarball: 'https://example.invalid/zig', shasum: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'}
    let index = {master: {x86_64-linux: $good}, '0.9.0': {x86_64-linux: $good}, '0.10.0': {x86_64-linux: $good}, '0.11.0': {x86_64-linux: {tarball: 'missing-hash'}}, '0.12.0': {}}
    assert equal (zig_latest $index).version '0.10.0'
    assert error { zig_latest {master: {x86_64-linux: $good}} }
}

def "test updater: setup-nu pin must be unambiguous" [] {
    let workflow = {jobs: {test: {steps: [{uses: 'hustcer/setup-nu@v3', with: {version: '0.116.1'}}]}}}
    assert equal (repo_nu $workflow) '0.116.1'
    assert error { repo_nu {jobs: {test: {steps: []}}} }
}
def "test updater: verification is conservative about unseen and baseline failures" [] {
    let log = "DARLING_OUTPUT /tmp/exe-0123456789abcdef\ntest a::passes ... ok\ntest a::fails ... FAILED\nDARLING_RESULT /tmp/exe-0123456789abcdef 1\n"
    let current = observed_results $log
    let summary = verification_summary $current {skip: [{test: 'passes'} {test: 'hangs'}]} {tests: [{binary: exe, name: 'a::fails', status: ok}], binaries: [{name: exe, code: 0}]}
    assert equal ($summary.passes | get name) ['a::passes']
    assert equal $summary.unseen [hangs]
    assert equal ($summary.new | get name) ['a::fails']
    assert equal ($summary.new_binaries | get name) [exe]
}
def main [] { run-tests }

def "test updater: apply is atomic on download or hash failure and idempotent on a fixture" [] {
    let dir = mktemp -d
    let ci = $dir | path join scripts ci
    let dfile = $ci | path join darling Dockerfile
    let wf = $dir | path join .github workflows ci.yml
    let bin = $dir | path join bin
    mkdir ($ci | path join darling) ($dir | path join .github workflows) $bin
    fixture | save -f $dfile
    cp ($env.FILE_PWD | path join ../ci/darling_update.nu) ($ci | path join darling_update.nu)
    'jobs:
  gate:
    steps:
      - uses: hustcer/setup-nu@v3
        with:
          version: "0.116.1"
' | save -f $wf
    r#'
#!/bin/sh
case "$*" in
  *index.json*) printf "%s" '{"0.15.0":{"x86_64-linux":{"tarball":"https://ziglang.org/download/0.15.0/zig-x86_64-linux-0.15.0.tar.xz","shasum":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}}' ;;
  *) if [ "$FAIL_DL" = yes ]; then exit 1; fi ;;
esac
'# | str trim -l | save -f ($bin | path join curl)
    '#!/bin/sh
if [ "$BAD_HASH" = yes ]; then
  echo "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb  file"
else
  echo "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  file"
fi
' | save -f ($bin | path join sha256sum)
    chmod +x ($bin | path join curl) ($bin | path join sha256sum)
    let script = $ci | path join darling_update.nu
    let failed = with-env {PATH: ([$bin] | append $env.PATH), FAIL_DL: yes} { ^nu $script apply --only zig | complete }
    assert ($failed.exit_code != 0)
    assert equal (open --raw $dfile) (fixture)
    let mismatch = with-env {PATH: ([$bin] | append $env.PATH), BAD_HASH: yes} { ^nu $script apply --only zig | complete }
    assert ($mismatch.exit_code != 0)
    assert equal (open --raw $dfile) (fixture)
    let ok = with-env {PATH: ([$bin] | append $env.PATH)} { ^nu $script apply --only zig | complete }
    assert equal $ok.exit_code 0 $ok.stderr
    let updated = open --raw $dfile
    assert equal (parse_pins $updated).zig.version '0.15.0'
    let again = with-env {PATH: ([$bin] | append $env.PATH)} { ^nu $script apply --only zig | complete }
    assert equal $again.exit_code 0 $again.stderr
    assert equal (open --raw $dfile) $updated
    r#'
#!/bin/sh
case "$*" in
  *darlinghq*)
    if [ "$NEW_DARLING" = yes ]; then
      printf '%s' '{"tag_name":"v0.1.3","assets":[{"name":"debs_noble_amd64.zip","browser_download_url":"https://github.com/darlinghq/darling/releases/download/v0.1.3/debs_noble_amd64.zip"}]}'
    else
      printf '%s' '{"tag_name":"v0.1.20260608","assets":[{"name":"debs_20260608.zip","browser_download_url":"https://github.com/darlinghq/darling/releases/download/v0.1.20260608/debs_20260608.zip"}]}'
    fi ;;
  *) echo offline >&2; exit 1 ;;
esac
'# | str trim -l | save -f ($bin | path join gh)
    chmod +x ($bin | path join gh)
    let summary = $dir | path join summary
    '' | save -f $summary
    let check = with-env {PATH: ([$bin] | append $env.PATH), GITHUB_STEP_SUMMARY: $summary} { ^nu $script check | complete }
    assert equal $check.exit_code 0 $check.stderr
    assert ($check.stdout | str contains '| darling | v0.1.20260608 | v0.1.20260608 | current |')
    assert ($check.stdout | str contains '| nushell | 0.116.1 | - | error |')
    assert ($check.stderr | str contains 'nushell:')
    assert ((open --raw $summary) | str contains '| zig |')
    let strict = with-env {PATH: ([$bin] | append $env.PATH)} { ^nu $script check --strict | complete }
    assert equal $strict.exit_code 1
    let darling = with-env {PATH: ([$bin] | append $env.PATH), NEW_DARLING: yes} { ^nu $script apply --only darling | complete }
    assert equal $darling.exit_code 0 $darling.stderr
    let pin = (parse_pins (open --raw $dfile)).darling
    assert equal $pin.version 'v0.1.3'
    assert equal $pin.url 'https://github.com/darlinghq/darling/releases/download/v0.1.3/debs_noble_amd64.zip'
    assert equal $pin.sha256 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
    rm -rf $dir
}
