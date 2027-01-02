#!/usr/bin/env nu
# Runs the macOS (x86_64-apple-darwin) Rust test binaries under Darling (https://github.com/darlinghq/darling)
# on a Linux x86_64 runner, to cut macOS-runner queue time. The binaries are cross-compiled with
# cargo-zigbuild, so no Mac is needed.
#
#   nu scripts/ci/darling_tests.nu install [--tag <tag>]                 installs Darling from its GitHub release
#   nu scripts/ci/darling_tests.nu build [--target <t>]                  cross-compiles protocol + core tests, prints their paths
#   nu scripts/ci/darling_tests.nu run <exe>... [--allow-fail]           runs each under Darling, prints a summary
#   nu scripts/ci/darling_tests.nu ci <dir>                              build, smoke, and run with logs
#   nu scripts/ci/darling_tests.nu docker <dir> [--image <tag>] [--rebuild]  run in Docker
#
# Darling mounts the host filesystem under /Volumes/SystemRoot; `darling <abs path>` runs a binary.
# --allow-fail is the trial mode: the table is printed but the exit code is always 0.

# The test executables cargo reports for a --message-format=json run: compiler-artifact
# messages of the test profile with an executable. Deduplicated and sorted.
export def test_executables [lines: list<string>]: nothing -> list<string> {
    $lines
    | where {|l| $l starts-with "{" }
    | each {|l| $l | from json }
    | where {|m| ($m.reason? == "compiler-artifact") and ($m.profile?.test? | default false) and ($m.executable? != null) }
    | get executable
    | uniq
    | sort
}

# Cargo's JSON diagnostics go to stdout, not stderr. Preserve them on failure.
export def compiler_diagnostics [lines: list<string>]: nothing -> list<string> {
    $lines
    | where {|l| $l starts-with "{" }
    | each {|l| $l | from json }
    | where {|m| $m.reason? == "compiler-message" and $m.message?.rendered? != null }
    | each {|m| $m.message.rendered }
}

# Preserve the workspace scope of the SDK-free Darling job.
export def build_scope []: nothing -> list<string> {
    [--workspace --exclude stem_mqtt_nif --exclude stem-mqtt-dashboard --all-features]
}

# In the trial, the line-tables-only protocol binary exited before --list;
# the same tests with no debug info started and ran under Darling.
export def build_env []: nothing -> record { {CARGO_PROFILE_DEV_DEBUG: "0"} }

# Counts the results ({ exe, code }) that passed (code 0) and failed.
export def summarize [results: list]: nothing -> record<passed: int, failed: int> {
    let passed = $results | where code == 0 | length
    { passed: $passed, failed: (($results | length) - $passed) }
}

# Docker cache is keyed by the complete Dockerfile, not by the checkout path.
export def docker_image_tag [sha256: string]: nothing -> string {
    $"stem-mqtt-darling:($sha256)"
}

# Arguments after `docker create --cidfile <path>`. No host path is mounted:
# a runner container may see a completely different filesystem from its daemon.
export def docker_create_args [image: string, --no-skips, --show-output]: nothing -> list<string> {
    let flags = (if $no_skips { ' --no-skips' } else { '' }) + (if $show_output { ' --show-output' } else { '' })
    [--privileged --security-opt apparmor=unconfined --workdir /workspace
     $image bash -c $'mkdir -p /mnt/dp /out && mount -t tmpfs tmpfs /mnt/dp && export DPREFIX=/mnt/dp/prefix && exec nu scripts/ci/darling_tests.nu ci /out($flags)']
}

export def docker_build_args [image: string, context: string, --rebuild]: nothing -> list<string> {
    [build] | append (if $rebuild { [--no-cache --pull] } else { [] }) | append [-t $image $context]
}

# Run one disposable privileged container. The CLI's cidfile is local even when
# the daemon is on the host. A trap copies partial results and removes the
# container on success, failure, timeout, or normal termination signals.
def "main docker" [dir: path, --image: string, --rebuild, --no-skips, --show-output] {
    let dest = $dir | path expand
    let root = $env.FILE_PWD | path join ../.. | path expand
    let context = $root | path join scripts ci darling
    let dockerfile = $context | path join Dockerfile
    let tag = $image | default (docker_image_tag (open --raw $dockerfile | hash sha256))
    mkdir $dest
    # Do not publish an earlier run's results when this build fails early.
    for name in [executables.txt build-errors.log smoke.log results.log results-errors.log] {
        rm -f ($dest | path join $name)
    }
    let inspect = (^docker image inspect $tag | complete)
    if $rebuild or $inspect.exit_code != 0 {
        let args = if $rebuild { docker_build_args $tag $context --rebuild } else { docker_build_args $tag $context }
        ^timeout --kill-after=10s 30m docker ...$args
        if $env.LAST_EXIT_CODE != 0 { exit $env.LAST_EXIT_CODE }
    }
    let args = docker_create_args $tag --no-skips=$no_skips --show-output=$show_output
    let script = r#'set -o pipefail
out=$1; shift
scratch=$(mktemp -d) || exit 1
cidfile="$scratch/cid"
child=
cleanup() {
  rc=$?
  trap - EXIT HUP INT TERM
  if [ -n "$child" ]; then
    kill "$child" 2>/dev/null || true
    wait "$child" 2>/dev/null || true
  fi
  if [ -s "$cidfile" ]; then
    cid=$(cat "$cidfile")
    if ! timeout -k 5s 60s docker cp "$cid:/out/." "$out/"; then
      echo "Could not copy Darling results from $cid" >&2
      if [ "$rc" -eq 0 ]; then rc=1; fi
    fi
    if ! timeout -k 5s 60s docker rm -f "$cid" >/dev/null; then
      echo "Could not remove container $cid; remove it manually" >&2
      if [ "$rc" -eq 0 ]; then rc=1; fi
    fi
  fi
  rm -rf "$scratch"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
# Docker creates the container before we copy anything, so the daemon never
# resolves a bind-mount source path from the runner's filesystem.
timeout -k 10s 2m docker create --cidfile "$cidfile" "$@" >/dev/null || exit $?
cid=$(cat "$cidfile")
# Include tracked files and non-ignored untracked changes, but not .git, target,
# credentials in ignored files, or build caches. Preserve working-tree contents.
git ls-files -z --cached --others --exclude-standard --deduplicate |
  tar --null --verbatim-files-from --ignore-failed-read -T - -cf - |
  timeout -k 10s 5m docker cp - "$cid:/workspace" || exit $?
# wait on a background client so bash handles termination immediately rather
# than deferring its trap until the entire test has finished.
timeout -k 10s 25m docker start -a "$cid" &
child=$!
wait "$child"
rc=$?
child=
exit "$rc"'#
    cd $root
    ^bash -c $script bash $dest ...$args
    if $env.LAST_EXIT_CODE != 0 { exit $env.LAST_EXIT_CODE }
}

def "main install" [--tag: string = "latest"] {
    let dir = mktemp --directory
    if $tag == "latest" {
        ^gh release download -R darlinghq/darling --pattern 'debs_*.zip' --dir $dir
    } else {
        ^gh release download $tag -R darlinghq/darling --pattern 'debs_*.zip' --dir $dir
    }
    let zip = glob $"($dir)/debs_*.zip"
    if ($zip | is-empty) {
        error make --unspanned { msg: $"no debs_*.zip asset found in the Darling release ($tag)" }
    }
    ^unzip -o $zip.0 -d $dir
    let debs = glob $"($dir)/**/*.deb"
    if ($debs | is-empty) {
        error make --unspanned { msg: "no .deb files found in the Darling release asset" }
    }
    # The debs are built for Ubuntu noble (24.04): run on ubuntu-24.04, install all together (metapackages depend on each other).
    ^sudo apt-get update
    ^sudo apt-get install -y ...$debs
    let v = ^darling --version | complete
    if $v.exit_code != 0 {
        error make --unspanned { msg: $"darling is not usable after install: ($v.stderr | str trim)" }
    }
    print ($v.stdout | str trim)
}

def "main build" [--target: string = "x86_64-apple-darwin", --package: list<string> = []] {
    let scope = if ($package | is-empty) { build_scope } else { $package | each {|p| ["-p" $p] } | flatten }
    let r = with-env (build_env) { ^cargo zigbuild --target $target --tests --message-format=json ...$scope | complete }
    if $r.exit_code != 0 {
        compiler_diagnostics ($r.stdout | lines) | each {|diagnostic| print -e $diagnostic }
        print -e $r.stderr
        error make --unspanned { msg: $"cargo zigbuild failed with exit code ($r.exit_code)" }
    }
    test_executables ($r.stdout | lines) | each {|e| print $e }
    null
}

# libtest `--skip` args for the tests Darling cannot run (scripts/ci/darling_skip.toml).
export def skip_args [file: path]: nothing -> list<string> {
    if not ($file | path exists) { return [] }
    (open $file).skip? | default [] | each {|s| ["--skip" $s.test] } | flatten
}

# True when `exe` is a whole binary listed under [[skip_binary]] (crate dir + name, hash stripped).
export def binary_skipped [exe: string, file: path]: nothing -> bool {
    if not ($file | path exists) { return false }
    let skips = (open $file).skip_binary? | default []
    let name = $exe | path basename | str replace -r '-[0-9a-f]{16}$' ''
    let crate = $exe | path split | where {|p| $p =~ '^stem-mqtt' } | last | default ''
    $skips | any {|s| $s.name == $name and ($s.crate? | default $crate) == $crate }
}

# Run one test binary under Darling in its own session (setsid), output to files, and kill the
# whole process group on completion or timeout. A plain `timeout` only signals `darling`: its
# mldr children can outlive it and contaminate subsequent runs or hold output pipes open.
export def run_one [abs: string, skips: list<string>, threads: int, secs: int, --launcher: string = "darling", --extra-args: list<string> = []]: nothing -> record {
    let out = (mktemp -t darling-out-XXXXXX)
    let err = (mktemp -t darling-err-XXXXXX)
    let script = r#'out=$1; err=$2; secs=$3; shift 3
# own session + process group (pgid == pid) so one kill reaches darling and its mldr children
if command -v setsid >/dev/null 2>&1; then
  setsid "$@" </dev/null >"$out" 2>"$err" &
else
  perl -e 'use POSIX; setsid(); exec @ARGV' -- "$@" </dev/null >"$out" 2>"$err" &
fi
pid=$!
n=0
while kill -0 $pid 2>/dev/null; do
  if [ $n -ge $secs ]; then
    kill -KILL -- -$pid 2>/dev/null
    pkill -KILL -s $pid 2>/dev/null
    echo 124; exit 0
  fi
  sleep 1; n=$((n+1))
done
wait $pid; code=$?
# The launcher may exit while descendants remain. Do not let them leak into the next test.
kill -KILL -- -$pid 2>/dev/null
pkill -KILL -s $pid 2>/dev/null
echo "$code"'#
    # Darling can exit during a panic before libtest flushes its captured output.
    let code = (^bash -c $script bash $out $err ($secs | into string) $launcher $abs --nocapture --test-threads ($threads | into string) ...$skips ...$extra_args | str trim | into int)
    let r = { exit_code: $code, stdout: (open --raw $out), stderr: (open --raw $err) }
    rm -f $out $err
    $r
}

# Only suites with recurrent multi-test process failures in the hosted Darling
# artifacts use per-test processes. Every selected test is still run; this is
# not a new exclusion and does not change the standard native macOS gate.
export def isolate_tests [exe: string]: nothing -> bool {
    let name = $exe | path basename | str replace -r '-[0-9a-f]{16}$' ''
    let crate = $exe | path split | where {|p| $p =~ '^stem-mqtt' } | last | default ''
    (
        ($crate == 'stem-mqtt-broker' and $name in [wire integration]) or
        ($crate == 'stem-mqtt-client-blocking' and $name in [mqtt_client_blocking tls]) or
        ($crate == 'stem-mqtt-client' and $name in [robustness_auth mqtt_client])
    )
}

# The newly isolated suites run once per case. Retrying them independently
# would tolerate more aggregate failures than retrying the original binary.
export def single_attempt_isolation [exe: string]: nothing -> bool {
    let name = $exe | path basename | str replace -r '-[0-9a-f]{16}$' ''
    let crate = $exe | path split | where {|p| $p =~ '^stem-mqtt' } | last | default ''
    ($crate == 'stem-mqtt-broker' and $name == 'integration') or ($crate == 'stem-mqtt-client' and $name == 'mqtt_client')
}

# Discover with the same libtest skips, then run each exact name in a fresh
# process. Fail closed on discovery errors, an incomplete or empty listing,
# or a zero-test / ignored result: launcher exit alone does not prove coverage.
export def run_isolated [abs: string, skips: list<string>, threads: int, secs: int, attempts: int, --launcher: string = 'darling']: nothing -> record {
    mut listing = { exit_code: 1, stdout: '', stderr: '' }
    mut discovery_attempt = 0
    mut discovery_errors = ''
    while $listing.exit_code != 0 and $discovery_attempt < $attempts {
        $discovery_attempt += 1
        $listing = (run_one $abs $skips $threads $secs --launcher $launcher --extra-args [--list])
        if $listing.exit_code != 0 {
            $discovery_errors = $"($discovery_errors)discovery attempt ($discovery_attempt): exit ($listing.exit_code)\n($listing.stdout)\n($listing.stderr)\n"
        }
    }
    if $listing.exit_code != 0 {
        return { exit_code: 1, stdout: '', stderr: $discovery_errors, observed: '' }
    }
    let names = ($listing.stdout | lines | where {|line| $line ends-with ': test' } | each {|line| $line | str replace -r ': test$' '' })
    let counts = ($listing.stdout | lines | parse --regex '^(?<count>[0-9]+) tests?, [0-9]+ benchmarks?$')
    let complete = if ($counts | length) == 1 { ($counts.0.count | into int) == ($names | length) } else { false }
    if ($names | is-empty) or (($names | uniq | length) != ($names | length)) or not $complete {
        return { exit_code: 1, stdout: '', stderr: $"($discovery_errors)empty, duplicate, or incomplete test listing:\n($listing.stdout)\n($listing.stderr)", observed: '' }
    }
    mut log = $"discovered ($names | length) tests for isolated execution\n"
    if $discovery_attempt > 1 { $log = $"($log)::warning::($abs) discovery needed ($discovery_attempt) attempts under Darling\n" }
    mut errors = $discovery_errors
    mut observed = ''
    mut failures = 0
    for name in $names {
        mut attempt = 0
        mut passed = false
        mut result = { exit_code: 1, stdout: '', stderr: '' }
        while $attempt < $attempts and not $passed {
            $attempt += 1
            $result = (run_one $abs $skips $threads $secs --launcher $launcher --extra-args [$name --exact])
            let lines = $result.stdout | lines
            $passed = $result.exit_code == 0 and ('running 1 test' in $lines) and ($lines | any {|line| $line starts-with 'test result: ok. 1 passed; 0 failed; 0 ignored;' })
            if not $passed {
                $errors = $"($errors)── ($abs) :: ($name) attempt ($attempt) exit ($result.exit_code) ──\n($result.stdout)\n($result.stderr)\n"
            }
        }
        $observed = $"($observed)($result.stdout)\n"
        if $passed {
            $log = $"($log)  PASS ($name) attempt ($attempt)/($attempts)\n"
            if $attempt > 1 { $log = $"($log)::warning::($abs) :: ($name) needed ($attempt) attempts under Darling\n" }
        } else {
            $failures += 1
            $log = $"($log)  FAIL ($name) after ($attempt) attempts\n"
        }
    }
    { exit_code: (if $failures == 0 { 0 } else { 1 }), stdout: $log, stderr: $errors, observed: $observed }
}

def "main run" [...exe: string, --allow-fail, --skip-file: path = "scripts/ci/darling_skip.toml", --no-skips, --show-output, --test-threads: int = 1, --attempts: int = 3, --timeout-secs: int = 120] {
    let skips = if $no_skips { [] } else { skip_args $skip_file }
    mut results = []
    for e in $exe {
        if (not $no_skips) and (binary_skipped $e $skip_file) {
            print $"⏭ ($e) skipped, see scripts/ci/darling_skip.toml"
            continue
        }
        let abs = $e | path expand
        print $"▶ ($e)"
        if (isolate_tests $e) {
            let case_attempts = if (single_attempt_isolation $e) { [$attempts 1] | math min } else { $attempts }
            let isolated = (run_isolated $abs $skips $test_threads $timeout_secs $case_attempts)
            print $isolated.stdout
            if ($isolated.stderr | is-not-empty) { print -e $isolated.stderr }
            if $show_output {
                print $"DARLING_OUTPUT ($e)"
                print $isolated.observed
                print $"DARLING_RESULT ($e) ($isolated.exit_code)"
            }
            $results = $results | append { exe: $e, code: $isolated.exit_code }
            continue
        }
        # Darling flakes now and then (a binary exits 1 before main, with no output). A real
        # failure fails every attempt; a flake passes on retry and is logged, not hidden.
        mut r = { exit_code: 1, stdout: "", stderr: "" }
        mut attempt = 0
        while $r.exit_code != 0 and $attempt < $attempts {
            $attempt += 1
            # timeout: a hung darling must not stall the job (124 = timed out)
            $r = (run_one $abs $skips $test_threads $timeout_secs)
            print $"  attempt ($attempt)/($attempts): exit ($r.exit_code)"
            if $r.exit_code != 0 {
                print -e $"── ($e) attempt ($attempt) ──"
                print -e $r.stdout
                print -e $r.stderr
            }
        }
        if $show_output {
            print $"DARLING_OUTPUT ($e)"
            print $r.stdout
            print $"DARLING_RESULT ($e) ($r.exit_code)"
        }
        if $r.exit_code == 0 and $attempt > 1 {
            print $"::warning::($e) needed ($attempt) attempts under Darling"
        }
        $results = $results | append { exe: $e, code: $r.exit_code }
    }
    print ($results | each {|r| { exe: $r.exe, code: $r.code, result: (if $r.code == 0 { "pass" } else { "fail" }) } })
    let s = summarize $results
    print $"passed: ($s.passed), failed: ($s.failed)"
    if $s.failed > 0 and not $allow_fail { exit 1 }
}

# Cargo embeds absolute workspace paths in CARGO_BIN_EXE_*. Create the mapping
# through the guest mount: modifying the overlay upperdir from Linux while it
# is mounted can leave the new symlink invisible to the guest.
export def workspace_smoke_args [workspace: string, mounted_workspace: string]: nothing -> list<string> {
    let script = r#'workspace=$1
mounted_workspace=$2
if [ -e "$workspace" ] && [ ! -L "$workspace" ]; then
    echo "cannot map workspace over existing guest path: $workspace" >&2
    exit 1
fi
mkdir -p "$(dirname "$workspace")"
ln -sfn "$mounted_workspace" "$workspace"
if [ ! -r "$workspace/Cargo.toml" ]; then
    echo "workspace mapping is not readable: $workspace" >&2
    exit 1
fi
uname -a'#
    [shell /bin/sh -eu -c $script sh $workspace $mounted_workspace]
}

# Save each suite's progress as it happens so the outer container deadline
# cannot erase the last test started or any completed results.
export def run_with_diagnostics [dir: path, ...command: string] {
    ^bash -o pipefail -c 'out=$1; err=$2; shift 2; "$@" 2>"$err" | tee "$out"' bash ($dir | path join results.log) ($dir | path join results-errors.log) ...$command
}

# Run CI with files for diagnostics: darlingserver can inherit pipes, so smoke's
# stdin and output go to files. DPREFIX must be on an overlay-compatible filesystem.
def "main ci" [dir: path, --no-skips, --show-output] {
    let dir = $dir | path expand
    mkdir $dir
    let script = $env.CURRENT_FILE
    print 'Darling: cross-compiling test binaries'
    let build = (^nu $script build | complete)
    $build.stdout | save -f ($dir | path join executables.txt)
    $build.stderr | save -f ($dir | path join build-errors.log)
    if $build.exit_code != 0 {
        print -e $build.stderr
        exit $build.exit_code
    }
    let exes = $build.stdout | lines | where {|e| not ($e | is-empty) }
    if ($exes | is-empty) { error make --unspanned {msg: "cargo produced no test executables"} }
    let smoke_log = $dir | path join smoke.log
    let workspace = $env.PWD
    let smoke_args = workspace_smoke_args $workspace $"/Volumes/SystemRoot($workspace)"
    let smoke = (^bash -c 'log=$1; shift; exec timeout --kill-after=10 90 darling "$@" </dev/null >"$log" 2>&1' bash $smoke_log ...$smoke_args | complete)
    print (open --raw $smoke_log)
    if $smoke.exit_code != 0 { exit $smoke.exit_code }
    let flags = (if $no_skips { [--no-skips] } else { [] }) | append (if $show_output { [--show-output] } else { [] })
    print $"Darling: running ($exes | length) test binaries"
    run_with_diagnostics $dir nu $script run ...$exes ...$flags
    let run_code = $env.LAST_EXIT_CODE
    let stderr = (open --raw ($dir | path join results-errors.log))
    if ($stderr | is-not-empty) { print -e $stderr }
    if $run_code != 0 { exit $run_code }
}

def main [] { print "nu scripts/ci/darling_tests.nu install | build | run <exe>... | ci <dir> | docker <dir>" }
