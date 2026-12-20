#!/usr/bin/env nu
# Inspect or update the explicitly pinned Docker toolchain. Network and downloads
# are deliberately outside the exported, fixture-testable text transformations.

const TOOLS = [darling zig nushell cargo-zigbuild rust]

def root [] { $env.FILE_PWD | path join ../.. | path expand }
def dockerfile [] { root | path join scripts ci darling Dockerfile }

def one [text: string, pattern: string, label: string]: nothing -> string {
    let found = $text | parse --regex $pattern | get value | uniq
    if ($found | length) != 1 { error make --unspanned {msg: $"expected one consistent ($label) in Dockerfile"} }
    $found | first
}

# Reject ambiguous or inconsistent repeated versions instead of rewriting a partial pin.
export def parse_pins [text: string]: nothing -> record {
    let darling_url = one $text '(?<value>https://github\.com/darlinghq/darling/releases/download/v[A-Za-z0-9._-]+/debs_[A-Za-z0-9._-]+\.zip) -o /tmp/debs\.zip' darling-url
    let darling_tag = $darling_url | split row '/' | last 2 | first
    let zig = one $text 'zig-(?:x86_64-linux-)?(?<value>\d+\.\d+\.\d+)(?:-x86_64-linux)?\.tar\.xz' zig
    let zig_dir = one $text 'ziglang\.org/download/(?<value>\d+\.\d+\.\d+)/' zig-directory
    let nu_ver = one $text 'nu-(?<value>\d+\.\d+\.\d+)-x86_64-unknown-linux-musl' nushell
    let nu_release = one $text 'nushell/releases/download/(?<value>\d+\.\d+\.\d+)/' nushell-release
    if $zig != $zig_dir or $nu_ver != $nu_release { error make --unspanned {msg: 'inconsistent Dockerfile version references'} }
    {
        darling: {version: $darling_tag, url: $darling_url, sha256: (one $text "echo '(?<value>[0-9a-f]{64})  /tmp/debs\\.zip'" darling-hash)}
        zig: {version: $zig, sha256: (one $text "echo '(?<value>[0-9a-f]{64})  /tmp/zig\\.tar\\.xz'" zig-hash)}
        nushell: {version: $nu_ver, sha256: (one $text "echo '(?<value>[0-9a-f]{64})  /tmp/nu\\.tar\\.gz'" nushell-hash)}
        cargo-zigbuild: {version: (one $text 'cargo install cargo-zigbuild --version (?<value>\d+\.\d+\.\d+)' cargo-zigbuild)}
        rust: {version: (one $text '--default-toolchain (?<value>\d+\.\d+\.\d+)' rust)}
    }
}

# Only replace tool-specific tokens, never generic version strings shared by tools.
export def rewrite_pins [text: string, updates: record]: nothing -> string {
    let old = parse_pins $text
    mut out = $text
    for tool in ($updates | columns) {
        if $tool not-in $TOOLS { error make --unspanned {msg: $"unknown tool: ($tool)"} }
        let new = $updates | get $tool
        let before = $old | get $tool
        if $tool in [darling zig nushell] and (($new.sha256? | default '') !~ '^[0-9a-f]{64}$') {
            error make --unspanned {msg: $"no valid sha256 for ($tool)"}
        }
        if $tool == darling {
            $out = $out | str replace $before.url $new.url
        } else if $tool == zig {
            $out = $out | str replace --all $"download/($before.version)/" $"download/($new.version)/" | str replace --all $"zig-x86_64-linux-($before.version).tar.xz" $"zig-x86_64-linux-($new.version).tar.xz"
        } else if $tool == nushell {
            $out = $out | str replace --all $"nushell/releases/download/($before.version)/" $"nushell/releases/download/($new.version)/" | str replace --all $"nu-($before.version)-x86_64-unknown-linux-musl" $"nu-($new.version)-x86_64-unknown-linux-musl"
        } else if $tool == cargo-zigbuild {
            $out = $out | str replace $"cargo install cargo-zigbuild --version ($before.version)" $"cargo install cargo-zigbuild --version ($new.version)"
        } else {
            $out = $out | str replace $"--default-toolchain ($before.version)" $"--default-toolchain ($new.version)"
        }
        if $tool in [darling zig nushell] { $out = $out | str replace $before.sha256 $new.sha256 }
    }
    let result = parse_pins $out
    for tool in $TOOLS {
        let expected = if $tool in ($updates | columns) { $updates | get $tool } else { $old | get $tool }
        if ($result | get $tool) != $expected { error make --unspanned {msg: $"rewrite failed for ($tool)"} }
    }
    $out
}

export def repo_nu [workflow: record]: nothing -> string {
    let versions = $workflow.jobs | values | each {|job| $job.steps? | default [] } | flatten
        | where {|step| ($step.uses? | default '' | str starts-with 'hustcer/setup-nu@') }
        | each {|step| $step.with.version | into string } | uniq
    if ($versions | length) != 1 { error make --unspanned {msg: 'CI must have exactly one setup-nu version'} }
    $versions | first
}

# Rows retain errors per tool, so a failed source never hides the other results.
export def status_rows [pins: record, latest: record, repo_version: string]: nothing -> list<record> {
    $TOOLS | each {|tool|
        let pinned = ($pins | get $tool).version
        let item = $latest | get $tool
        let status = if $tool == nushell and $repo_version != '' and $pinned != '?' and $pinned != $repo_version { if ($item.error? | default null) != null { 'mismatch (repo pin; lookup error)' } else { 'mismatch (repo pin)' } } else if ($item.error? | default null) != null { 'error' } else if $pinned != $item.version { if $tool == nushell { 'outdated (repo pinned)' } else { 'outdated' } } else { 'current' }
        {tool: $tool, pinned: $pinned, latest: ($item.version? | default '-'), status: $status, error: ($item.error? | default '')}
    }
}
export def strict_failure [rows: list]: nothing -> bool { $rows | any {|r| $r.status != 'current' } }
export def check_exit [rows: list, --strict]: nothing -> int { if $strict and (strict_failure $rows) { 1 } else { 0 } }
export def table_text [rows: list]: nothing -> string {
    [ '| tool | pinned | latest | status |' '| --- | --- | --- | --- |' ...($rows | each {|r| $"| ($r.tool) | ($r.pinned) | ($r.latest) | ($r.status) |" })] | str join "\n"
}

def get_json [url: string]: nothing -> any {
    let r = (^curl -fsSL --retry 2 --connect-timeout 15 --max-time 120 -H 'User-Agent: darling-pin-updater' $url | complete)
    if $r.exit_code != 0 { error make --unspanned {msg: $"download failed: ($r.stderr | str trim)"} }
    $r.stdout | from json
}
def gh_json [endpoint: string]: nothing -> any {
    if (which gh | is-not-empty) {
        let r = (^gh api $endpoint | complete)
        if $r.exit_code == 0 { return ($r.stdout | from json) }
    }
    get_json $"https://api.github.com/($endpoint)"
}
def release_asset [release: record, pattern: string]: nothing -> string {
    let assets = $release.assets | where {|a| $a.name =~ $pattern }
    if ($assets | length) != 1 { error make --unspanned {msg: $"expected exactly one release asset matching ($pattern)"} }
    $assets.0.browser_download_url
}
# Stable releases without the required archive and published shasum are unusable.
export def zig_latest [index: record]: nothing -> record {
    let candidates = $index | transpose version data | where {|r|
        $r.version =~ '^\d+\.\d+\.\d+$' and ($r.data.x86_64-linux?.tarball? | default '') != '' and ($r.data.x86_64-linux?.shasum? | default '') =~ '^[0-9a-f]{64}$'
    } | each {|r| {version: $r.version, parts: ($r.version | split row '.' | each {|v| $v | into int }), data: $r.data.x86_64-linux} }
        | sort-by parts --reverse
    if ($candidates | is-empty) { error make --unspanned {msg: 'no stable Zig with x86_64-linux asset and shasum'} }
    let z = $candidates | first
    {version: $z.version, url: $z.data.tarball, sha256: $z.data.shasum}
}

def lookup [tool: string]: nothing -> record {
    if $tool == darling {
        let r = gh_json repos/darlinghq/darling/releases/latest
        {version: $r.tag_name, url: (release_asset $r '^debs_.*\.zip$')}
    } else if $tool == nushell {
        let r = gh_json repos/nushell/nushell/releases/latest
        {version: ($r.tag_name | str replace -r '^v' '')}
    } else if $tool == zig {
        zig_latest (get_json https://ziglang.org/download/index.json)
    } else if $tool == cargo-zigbuild {
        {version: ((get_json https://crates.io/api/v1/crates/cargo-zigbuild).crate.max_stable_version)}
    } else {
        let r = (^curl -fsSL --retry 2 --connect-timeout 15 --max-time 120 https://static.rust-lang.org/dist/channel-rust-stable.toml | complete)
        if $r.exit_code != 0 { error make --unspanned {msg: $"Rust manifest download failed: ($r.stderr | str trim)"} }
        {version: ($r.stdout | from toml | get pkg.rust.version | split row ' ' | first)}
    }
}
def lookups []: nothing -> record {
    $TOOLS | reduce --fold {} {|tool, acc|
        let item = try { lookup $tool } catch {|e| {error: $e.msg} }
        $acc | insert $tool $item
    }
}

def download_hash [url: string]: nothing -> string {
    let file = mktemp -t darling-update-XXXXXX
    try {
        let r = (^curl -fsSL --retry 2 --connect-timeout 15 --max-time 1800 -o $file $url | complete)
        if $r.exit_code != 0 { error make --unspanned {msg: $"asset download failed: ($r.stderr | str trim)"} }
        let sum = (^sha256sum $file | complete)
        if $sum.exit_code != 0 { error make --unspanned {msg: 'sha256sum failed'} }
        let hash = $sum.stdout | split row ' ' | first
        if $hash !~ '^[0-9a-f]{64}$' { error make --unspanned {msg: 'invalid sha256sum output'} }
        rm -f $file
        $hash
    } catch {|e| rm -f $file; error make --unspanned {msg: $e.msg} }
}

def "main check" [--strict] {
    let parsed = try { {value: (parse_pins (open --raw (dockerfile)))} } catch {|e| {error: $e.msg} }
    let repo = try { {value: (repo_nu (open (root | path join .github workflows ci.yml)))} } catch {|e| {error: $e.msg} }
    let pins = if $parsed.error? != null { $TOOLS | reduce --fold {} {|t, acc| $acc | insert $t {version: '?'} } } else { $parsed.value }
    mut latest = lookups
    if $parsed.error? != null { $latest = $TOOLS | reduce --fold {} {|t, acc| $acc | insert $t {error: $"Dockerfile: ($parsed.error)"} } }
    if $repo.error? != null { $latest = $latest | update nushell {error: $"repo pin: ($repo.error)"} }
    let rows = status_rows $pins $latest ($repo.value? | default '')
    let table = table_text $rows
    print $table
    for row in $rows { if $row.error != '' { print -e $"($row.tool): ($row.error)" } }
    let affected = $rows | where {|r| $r.status != 'current' } | get tool
    if ($env.GITHUB_STEP_SUMMARY? | default '') != '' {
        try { $"## Darling toolchain\n\n($table)\n" | save --append $env.GITHUB_STEP_SUMMARY } catch {|e| print -e $"Could not write job summary: ($e.msg)" }
    }
    if ($affected | is-not-empty) { print $"::warning::Darling toolchain needs attention: ($affected | str join ', ')" }
    exit (check_exit $rows --strict=$strict)
}

def "main apply" [...tools: string, --only: string] {
    let selected = if $only == null { if ($tools | is-not-empty) { error make --unspanned {msg: "use --only before tool names"} }; $TOOLS } else { [$only ...$tools] }
    for t in $selected { if $t not-in $TOOLS { error make --unspanned {msg: $"unknown tool: ($t)"} } }
    let path = dockerfile
    let text = open --raw $path
    let pins = parse_pins $text
    let repo = repo_nu (open (root | path join .github workflows ci.yml))
    mut updates = {}
    for tool in $selected {
        let info = if $tool == nushell {
            let release = gh_json $"repos/nushell/nushell/releases/tags/($repo)"
            let name = $"nu-($repo)-x86_64-unknown-linux-musl.tar.gz"
            let assets = $release.assets | where {|a| $a.name == $name }
            if ($assets | length) != 1 { error make --unspanned {msg: $"expected exactly one ($name) asset"} }
            {version: $repo, url: $assets.0.browser_download_url}
        } else { lookup $tool }
        let old = $pins | get $tool
        if $info.version == $old.version { continue }
        if $tool == zig and $info.url != $"https://ziglang.org/download/($info.version)/zig-x86_64-linux-($info.version).tar.xz" {
            error make --unspanned {msg: 'Zig asset URL no longer matches the Dockerfile format; update manually'}
        }
        let new = if $tool in [darling zig nushell] {
            print $"Downloading ($tool) ($info.version) to establish sha256..."
            let hash = download_hash $info.url
            if $tool == zig and $hash != $info.sha256 { error make --unspanned {msg: 'Zig download does not match published shasum'} }
            let pin = {version: $info.version, sha256: $hash}
            if $tool == darling { $pin | insert url $info.url } else { $pin }
        } else { {version: $info.version} }
        $updates = $updates | insert $tool $new
    }
    let revised = rewrite_pins $text $updates
    if $revised == $text { print 'No changes.'; return }
    for tool in ($updates | columns) {
        let before = $pins | get $tool
        let after = $updates | get $tool
        print $"($tool): ($before.version) -> ($after.version)"
        if $tool in [darling zig nushell] { print $"  sha256: ($before.sha256) -> ($after.sha256)" }
    }
    $revised | save -f $path
}

def main [] { print 'nu scripts/ci/darling_update.nu check [--strict] | apply [--only [tool ...]] | verify' }

# Parse only explicit final-attempt libtest lines; a crash, timeout or mixed
# --nocapture output is not evidence that an unobserved test passed.
export def observed_results [log: string]: nothing -> record {
    mut exe = ''
    mut tests = []
    mut binaries = []
    for line in ($log | lines) {
        if ($line | str starts-with 'DARLING_OUTPUT ') {
            $exe = ($line | str replace 'DARLING_OUTPUT ' '' | path basename | str replace -r '-[0-9a-f]{16}$' '')
        } else if ($line | str starts-with 'DARLING_RESULT ') {
            let result = $line | parse --regex '^DARLING_RESULT (?<path>.+) (?<code>\d+)$'
            if ($result | is-not-empty) { $binaries = $binaries | append {name: $exe, path: $result.0.path, code: ($result.0.code | into int)} }
            $exe = ''
        } else if $exe != '' {
            let result = $line | parse --regex '^test (?<name>.+?) \.\.\. (?<status>ok|FAILED|ignored)$'
            if ($result | is-not-empty) { $tests = $tests | append {binary: $exe, name: $result.0.name, status: $result.0.status} }
        }
    }
    {tests: $tests, binaries: $binaries}
}

export def verification_summary [current: record, skips: record, baseline?: record]: nothing -> record {
    let patterns = $skips.skip? | default [] | get -o test | default []
    let passes = $current.tests | where {|t| $t.status == 'ok' and ($patterns | any {|p| $t.name | str contains $p }) }
    let unseen = $patterns | where {|p| not ($current.tests | any {|t| $t.name | str contains $p }) }
    let binary_skips = $skips.skip_binary? | default []
    let binary_passes = $current.binaries | where {|b| $b.code == 0 and ($binary_skips | any {|s| $s.name == $b.name and ($s.crate? == null or $s.crate in ($b.path | path split)) }) }
    let failures = $current.tests | where status == FAILED
    let binary_failures = $current.binaries | where {|b| $b.code != 0 }
    # Only call a failure new when the same test/binary was observed passing.
    let new = if $baseline == null { [] } else { $failures | where {|t| $baseline.tests | any {|b| $b.binary == $t.binary and $b.name == $t.name and $b.status == 'ok' } } }
    let new_binaries = if $baseline == null { [] } else { $binary_failures | where {|t| $baseline.binaries | any {|b| $b.name == $t.name and $b.code == 0 } } }
    {passes: $passes, unseen: $unseen, binary_passes: $binary_passes, failures: $failures, binary_failures: $binary_failures, new: $new, new_binaries: $new_binaries}
}

def "main verify" [--baseline: path] {
    let script = root | path join scripts ci darling_tests.nu
    let dest = mktemp -d -t darling-verify-XXXXXX
    print $"Verification logs: ($dest)"
    print 'Running the normal skipped suite with a clean image rebuild...'
    let normal = (^nu $script docker ($dest | path join normal) --rebuild --show-output | complete)
    print $normal.stdout
    if ($normal.stderr | is-not-empty) { print -e $normal.stderr }
    print $"Normal suite exit: ($normal.exit_code)"
    if not (($dest | path join normal results.log) | path exists) {
        print -e 'Build or smoke test did not complete; no no-skips comparison is possible.'
        exit 1
    }
    print 'Running again without skips (a known hanging test can cause a timeout)...'
    let unskipped = (^nu $script docker ($dest | path join no-skips) --no-skips --show-output | complete)
    print $unskipped.stdout
    if ($unskipped.stderr | is-not-empty) { print -e $unskipped.stderr }
    print $"No-skips suite exit: ($unskipped.exit_code)"
    let log = $dest | path join no-skips results.log
    if not ($log | path exists) { print -e 'No no-skips results available.'; exit 1 }
    let previous = if $baseline == null { null } else {
        let file = $baseline | path join no-skips results.log
        if not ($file | path exists) { error make --unspanned {msg: $"baseline missing ($file)"} }
        observed_results (open --raw $file)
    }
    let summary = verification_summary (observed_results (open --raw $log)) (open (root | path join scripts ci darling_skip.toml)) $previous
    print 'Skipped tests observed PASS (review before removing skips):'
    print $summary.passes
    print 'Skipped binaries observed PASS:'
    print $summary.binary_passes
    print 'Skipped test patterns not observed (not a pass):'
    print $summary.unseen
    print 'Observed failing tests and binaries:'
    print $summary.failures
    print $summary.binary_failures
    if $previous == null {
        print 'No baseline supplied: cannot classify failures as new. Run verify before updating and pass --baseline <log-dir> after updating.'
    } else {
        print 'New failures (observed passing in baseline):'
        print $summary.new
        print $summary.new_binaries
    }
    print 'Incomplete output, timeouts, retries and changed test names require manual log review; skips are never edited.'
    if $normal.exit_code != 0 or $unskipped.exit_code != 0 { exit 1 }
}
