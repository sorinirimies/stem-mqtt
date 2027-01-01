#!/usr/bin/env nu
use std/assert
use runner.nu *
use ../ci/verify_remote_tag.nu [parse_remote_tag check_remote_tag]

const A = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
const B = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'

def "test remote tag: peels annotated and accepts lightweight tags" [] {
    let direct = $"($A)(char tab)refs/tags/v1.2.3\n"
    let annotated = $"($B)(char tab)refs/tags/v1.2.3\n($A)(char tab)refs/tags/v1.2.3^{}\n"
    assert equal (parse_remote_tag $direct v1.2.3) $A
    assert equal (parse_remote_tag $annotated v1.2.3) $A
    assert error { parse_remote_tag '' v1.2.3 }
    assert error { parse_remote_tag $"($A)(char tab)refs/tags/v1.2.3^{}\n" v1.2.3 }
    assert error { parse_remote_tag $"($direct)($direct)" v1.2.3 }
    assert error { parse_remote_tag 'bad output' v1.2.3 }
    assert error { parse_remote_tag $direct 'not-a-release-tag' }
}

def "test remote tag: rejects moved deleted and unavailable tags" [] {
    let scratch = (mktemp --directory)
    let bin = ($scratch | path join bin)
    mkdir $bin
    let output = ($scratch | path join output)
    try {
        '#!/bin/sh
if [ "${FAIL_REMOTE:-}" = 1 ]; then exit 2; fi
cat "$REMOTE_OUTPUT"
' | save ($bin | path join git)
        ^chmod +x ($bin | path join git)
        let envs = {PATH: ($env.PATH | prepend $bin), REMOTE_OUTPUT: $output}
        $"($B)(char tab)refs/tags/v1.2.3\n($A)(char tab)refs/tags/v1.2.3^{}\n" | save $output
        with-env $envs { check_remote_tag v1.2.3 $A }
        assert error { with-env $envs { check_remote_tag v1.2.3 $B } }
        '' | save --force $output
        assert error { with-env $envs { check_remote_tag v1.2.3 $A } }
        assert error { with-env ($envs | insert FAIL_REMOTE '1') { check_remote_tag v1.2.3 $A } }
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}


def "test remote tag: real local Git detects moved and deleted annotated tags" [] {
    let scratch = (mktemp --directory)
    let repo = ($scratch | path join repo)
    mkdir $repo
    try {
        ^git -C $repo init -q
        'old' | save ($repo | path join tracked)
        ^git -C $repo -c core.hooksPath=/dev/null add tracked
        ^git -C $repo -c core.hooksPath=/dev/null -c commit.gpgsign=false -c user.name=Fixture -c user.email=fixture@example.invalid commit -q -m old
        ^git -C $repo -c user.name=Fixture -c user.email=fixture@example.invalid -c tag.gpgsign=false tag -a v1.2.3 -m old
        let old = (^git -C $repo rev-parse HEAD | str trim)
        check_remote_tag v1.2.3 $old $repo
        'new' | save --force ($repo | path join tracked)
        ^git -C $repo -c core.hooksPath=/dev/null add tracked
        ^git -C $repo -c core.hooksPath=/dev/null -c commit.gpgsign=false -c user.name=Fixture -c user.email=fixture@example.invalid commit -q -m new
        ^git -C $repo -c user.name=Fixture -c user.email=fixture@example.invalid -c tag.gpgsign=false tag -f -a v1.2.3 -m moved | ignore
        assert error { check_remote_tag v1.2.3 $old $repo }
        ^git -C $repo tag -d v1.2.3 | ignore
        assert error { check_remote_tag v1.2.3 $old $repo }
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}

def main [] { run-tests }
