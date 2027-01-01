#!/usr/bin/env nu
use std/assert
use runner.nu *
use ../ci/push_release_all.nu [release_snapshot ensure_unchanged tested_tag_refspecs]

# Only disposable local repositories and fake gate/push commands are used.
def "test push release: rejects tracked and untracked changes and changed commits" [] {
    let scratch = (mktemp --directory)
    let repo = ($scratch | path join repo)
    mkdir $repo
    try {
        ^git -C $repo init -q
        'clean' | save ($repo | path join tracked)
        ^git -C $repo -c core.hooksPath=/dev/null add tracked
        ^git -C $repo -c core.hooksPath=/dev/null -c commit.gpgsign=false -c user.name=Fixture -c user.email=fixture@example.invalid commit -q -m initial
        let before = (do { cd $repo; release_snapshot })
        do { cd $repo; ensure_unchanged $before }
        'modified' | save --force ($repo | path join tracked)
        assert error { do { cd $repo; release_snapshot } }
        assert error { do { cd $repo; ensure_unchanged $before } }
        ^git -C $repo checkout -q -- tracked
        'new' | save ($repo | path join untracked)
        assert error { do { cd $repo; release_snapshot } }
        assert error { do { cd $repo; ensure_unchanged $before } }
        rm ($repo | path join untracked)
        'committed change' | save --force ($repo | path join tracked)
        ^git -C $repo -c core.hooksPath=/dev/null add tracked
        ^git -C $repo -c core.hooksPath=/dev/null -c commit.gpgsign=false -c user.name=Fixture -c user.email=fixture@example.invalid commit -q -m later
        assert error { do { cd $repo; ensure_unchanged $before } }
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}

def "test push release: dirty before or during gate never invokes push" [] {
    let root = ($env.CURRENT_FILE | path join .. .. .. | path expand)
    let script = ($root | path join scripts ci push_release_all.nu)
    let scratch = (mktemp --directory)
    let repo = ($scratch | path join repo)
    let bin = ($scratch | path join bin)
    let gate_marker = ($scratch | path join gate-ran)
    let push_marker = ($scratch | path join push-ran)
    mkdir $repo $bin
    try {
        ^git -C $repo init -q
        'clean' | save ($repo | path join tracked)
        ^git -C $repo -c core.hooksPath=/dev/null add tracked
        ^git -C $repo -c core.hooksPath=/dev/null -c commit.gpgsign=false -c user.name=Fixture -c user.email=fixture@example.invalid commit -q -m initial
        ^git -C $repo remote add origin 'file:///unused-release-fixture'
        '#!/bin/sh
: > "$GATE_MARKER"
if [ "${LATE_DIRTY:-}" = 1 ]; then : > "$WORKTREE/late-untracked"; fi
if [ "${MOVE_COMMIT:-}" = 1 ]; then
  echo changed > "$WORKTREE/tracked"
  git -C "$WORKTREE" -c core.hooksPath=/dev/null add tracked
  git -C "$WORKTREE" -c core.hooksPath=/dev/null -c commit.gpgsign=false -c user.name=Fixture -c user.email=fixture@example.invalid commit -q -m moved
fi
exit 0
' | save ($bin | path join just)
        '#!/bin/sh
if [ "$1" = push ]; then
  printf "%s\n" "$@" >> "$PUSH_MARKER"
  if [ "${FAIL_ORIGIN:-}" = 1 ] && [ "$2" = origin ]; then exit 1; fi
  exit 0
fi
exec "$REAL_GIT" "$@"
' | save ($bin | path join git)
        ^chmod +x ($bin | path join just) ($bin | path join git)
        let envs = {PATH: ($env.PATH | prepend $bin), WORKTREE: $repo, GATE_MARKER: $gate_marker, PUSH_MARKER: $push_marker, REAL_GIT: (which git | first | get path)}
        'untracked' | save ($repo | path join before-untracked)
        let early = (with-env $envs { do { cd $repo; ^nu $script } | complete })
        assert ($early.exit_code != 0)
        assert not ($gate_marker | path exists)
        assert not ($push_marker | path exists)
        rm ($repo | path join before-untracked)
        let late = (with-env ($envs | insert LATE_DIRTY '1') { do { cd $repo; ^nu $script } | complete })
        assert ($late.exit_code != 0)
        assert ($gate_marker | path exists)
        assert not ($push_marker | path exists)
        assert ($late.stderr | str contains 'including untracked files')
        rm ($repo | path join late-untracked)
        let moved = (with-env ($envs | insert MOVE_COMMIT '1') { do { cd $repo; ^nu $script } | complete })
        assert ($moved.exit_code != 0)
        assert not ($push_marker | path exists)
        assert ($moved.stderr | str contains 'branch or commit changed')
        let sha = (^git -C $repo rev-parse HEAD | str trim)
        let branch = (^git -C $repo symbolic-ref --short HEAD | str trim)
        let clean = (with-env $envs { do { cd $repo; ^nu $script } | complete })
        assert equal $clean.exit_code 0
        assert ($push_marker | path exists)
        let args = (open --raw $push_marker | lines)
        assert equal $args [push origin $"($sha):refs/heads/($branch)"]
        rm $push_marker
        ^git -C $repo remote add gitea-microlab 'file:///another-unused-release-fixture'
        let failed = (with-env ($envs | insert FAIL_ORIGIN '1') { do { cd $repo; ^nu $script } | complete })
        assert ($failed.exit_code != 0)
        let attempts = (open --raw $push_marker | lines)
        assert ('origin' in $attempts and 'gitea-microlab' in $attempts)
        rm $push_marker
        ^git -C $repo remote remove origin
        ^git -C $repo remote remove gitea-microlab
        let no_remotes = (with-env $envs { do { cd $repo; ^nu $script } | complete })
        assert ($no_remotes.exit_code != 0)
        assert ($no_remotes.stderr | str contains 'No configured release remotes')
        assert not ($push_marker | path exists)
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}


def "test push release: only annotated tags on the tested commit are pushed" [] {
    let scratch = (mktemp --directory)
    let bin = ($scratch | path join bin)
    mkdir $bin
    try {
        '#!/bin/sh
case "$1" in
  for-each-ref) printf "%s\n" refs/tags/current refs/tags/old refs/tags/lightweight ;;
  cat-file) case "$3" in current-object|old-object) echo tag ;; light-object) echo commit ;; *) exit 1 ;; esac ;;
  rev-parse)
    case "$3" in
      "refs/tags/current^{object}") echo current-object ;;
      "refs/tags/old^{object}") echo old-object ;;
      "refs/tags/lightweight^{object}") echo light-object ;;
      "current-object^{commit}") echo tested-commit ;;
      "old-object^{commit}") echo old-commit ;;
      *) exit 1 ;;
    esac ;;
  *) exit 1 ;;
esac
' | save ($bin | path join git)
        ^chmod +x ($bin | path join git)
        let tags = (with-env {PATH: ($env.PATH | prepend $bin)} { tested_tag_refspecs 'tested-commit' })
        assert equal $tags ['current-object:refs/tags/current']
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}

def "test push release: real annotated ancestor tag is excluded" [] {
    let scratch = (mktemp --directory)
    let repo = ($scratch | path join repo)
    mkdir $repo
    try {
        ^git -C $repo init -q
        'old' | save ($repo | path join tracked)
        ^git -C $repo -c core.hooksPath=/dev/null add tracked
        ^git -C $repo -c core.hooksPath=/dev/null -c commit.gpgsign=false -c user.name=Fixture -c user.email=fixture@example.invalid commit -q -m old
        ^git -C $repo -c user.name=Fixture -c user.email=fixture@example.invalid -c tag.gpgsign=false tag -a v1.0.0 -m old
        'new' | save --force ($repo | path join tracked)
        ^git -C $repo -c core.hooksPath=/dev/null add tracked
        ^git -C $repo -c core.hooksPath=/dev/null -c commit.gpgsign=false -c user.name=Fixture -c user.email=fixture@example.invalid commit -q -m new
        ^git -C $repo -c user.name=Fixture -c user.email=fixture@example.invalid -c tag.gpgsign=false tag -a v1.0.1 -m current
        ^git -C $repo tag lightweight
        let sha = (^git -C $repo rev-parse HEAD | str trim)
        let object = (^git -C $repo rev-parse 'refs/tags/v1.0.1^{object}' | str trim)
        let specs = (do { cd $repo; tested_tag_refspecs $sha })
        assert equal $specs [$"($object):refs/tags/v1.0.1"]
    } catch { |error|
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}

def main [] { run-tests }
