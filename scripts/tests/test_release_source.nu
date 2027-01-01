#!/usr/bin/env nu
use std/assert
use runner.nu *

# Simulate an authorized moving branch with two versions. Once the first
# commit has been captured, every later checkout must remain on that commit
# and workspace validation must read that same tree, not the current branch.
def "test release source: moving branch cannot change the validated commit" [] {
    let root = ($env.CURRENT_FILE | path join .. .. .. | path expand)
    let source_script = ($root | path join scripts ci release_source.nu)
    let tag_script = ($root | path join scripts ci validate_tag.nu)
    let scratch = (mktemp --directory)
    try {
        ^git -C $scratch init -q
        '[workspace.package]
version = "1.2.3"' | save ($scratch | path join Cargo.toml)
        ^git -C $scratch -c core.hooksPath=/dev/null add Cargo.toml
        ^git -C $scratch -c core.hooksPath=/dev/null -c commit.gpgsign=false -c user.name=Fixture -c user.email=fixture@example.invalid commit -q -m first
        let captured = (do { cd $scratch; ^nu $source_script } | complete)
        assert equal $captured.exit_code 0
        let sha = ($captured.stdout | str trim | str replace 'sha=' '')
        assert ($sha =~ '^([0-9a-f]{40}|[0-9a-f]{64})$')
        '[workspace.package]
version = "1.2.4"' | save --force ($scratch | path join Cargo.toml)
        ^git -C $scratch -c core.hooksPath=/dev/null add Cargo.toml
        ^git -C $scratch -c core.hooksPath=/dev/null -c commit.gpgsign=false -c user.name=Fixture -c user.email=fixture@example.invalid commit -q -m second
        let moved = (^git -C $scratch rev-parse HEAD | str trim)
        assert ($moved != $sha)
        ^git -C $scratch checkout -q --detach $sha
        let checked = (do { cd $scratch; ^nu $source_script } | complete)
        assert equal ($checked.stdout | str trim) $"sha=($sha)"
        let old_version = (do { cd $scratch; ^nu $tag_script v1.2.3 --check-workspace } | complete)
        let wrong_version = (do { cd $scratch; ^nu $tag_script v1.2.4 --check-workspace } | complete)
        assert equal $old_version.exit_code 0
        assert ($wrong_version.exit_code != 0)
        assert ($wrong_version.stderr | str contains 'does not match workspace version')
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}

def main [] { run-tests }
