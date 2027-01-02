#!/usr/bin/env nu
# ──────────────────────────────────────────────────────────────────────────────
# stem-mqtt — Bump workspace version
# ──────────────────────────────────────────────────────────────────────────────
# Usage:
#   nu scripts/bump_version.nu <new_version> [--yes]
#
# Example:
#   nu scripts/bump_version.nu 0.2.0 --yes
#
# What it does:
#   1. Validates the supplied semantic version string.
#   2. Updates `workspace.package.version` in the root Cargo.toml.
#   3. Updates the `mqtt-proto` and `mqtt-client` internal dependency versions in the root Cargo.toml.
#   4. Updates the version badge in README.md (if present).
#   5. Runs `cargo fmt`, `cargo clippy`, and `cargo test`.
#   6. Generates / updates the CHANGELOG via git-cliff (if installed).
#   7. Creates a Git commit and an annotated tag.
# ──────────────────────────────────────────────────────────────────────────────

# ── Helpers ───────────────────────────────────────────────────────────────────

# Validate that a string looks like a semver (MAJOR.MINOR.PATCH with optional pre-release).
def validate_version [version: string] {
    let pattern = '^\d+\.\d+\.\d+(-[a-zA-Z0-9.]+)?$'
    if ($version | find --regex $pattern | is-empty) {
        print $"(ansi red)Error:(ansi reset) '($version)' is not a valid semantic version."
        exit 1
    }
}

# Replace the workspace.package.version line in the root Cargo.toml.
def update_workspace_version [version: string] {
    let cargo = (open Cargo.toml --raw)
    let updated = ($cargo | str replace --regex 'version\s*=\s*"[^"]+"' $'version      = "($version)"' )
    $updated | save --force Cargo.toml
    print $"(ansi green)✓(ansi reset) Updated workspace.package.version → ($version)"
}

# `Cargo.toml` text with the `mqtt-proto` and `mqtt-client` internal dependency versions set to
# `version` (every other line is left alone).
export def set_internal_dep_versions [text: string, version: string]: nothing -> string {
    $text | lines | each {|line|
        if ($line | find --regex '^mqtt-(client|proto)\s*=' | is-not-empty) {
            $line | str replace --regex 'version\s*=\s*"[^"]+"' $'version = "($version)"'
        } else {
            $line
        }
    } | str join "\n"
}

# Update the internal dependency versions (mqtt-proto, mqtt-client) in the root Cargo.toml.
def update_internal_dep_version [version: string] {
    set_internal_dep_versions (open Cargo.toml --raw) $version | save --force Cargo.toml
    print $"(ansi green)✓(ansi reset) Updated mqtt-proto and mqtt-client dependencies → ($version)"
}

# `mix.exs` text with its `@version` set to `version`.
export def set_mix_version [text: string, version: string]: nothing -> string {
    $text | str replace --regex '(?m)^(\s*@version\s+)"[^"]+"' $'${1}"($version)"'
}

# The Hex package carries its own version: Hex users never see Cargo.toml.
def update_mix_version [version: string] {
    let path = "packaging/elixir/mix.exs"
    set_mix_version (open --raw $path) $version | save --force $path
    print $"(ansi green)✓(ansi reset) Updated ($path) → ($version)"
}

# Update the crates.io version badge in README.md (if the badge exists).
def update_readme_badge [version: string] {
    if not ("README.md" | path exists) {
        print $"(ansi yellow)⚠(ansi reset) README.md not found — skipping badge update."
        return
    }
    let readme = (open README.md --raw)
    if ($readme =~ 'version-[0-9]+\.[0-9]+\.[0-9]+-blue') {
        let updated = (
            $readme
            | str replace --all --regex 'version-[0-9]+\.[0-9]+\.[0-9]+(-[a-zA-Z0-9]+)?-blue' $"version-($version)-blue"
        )
        $updated | save --force README.md
        print $"(ansi green)✓(ansi reset) Updated README.md version badge."
    } else {
        print $"(ansi yellow)⚠(ansi reset) No version badge found in README.md — skipping."
    }
}

# ── Main ──────────────────────────────────────────────────────────────────────

def main [
    new_version: string,  # New version in X.Y.Z format
    --yes (-y),           # Skip confirmation prompt (non-interactive)
] {
    print ""
    print $"(ansi cyan)══════════════════════════════════════════════════════════════(ansi reset)"
    print $"(ansi cyan)  stem-mqtt — Bump Version(ansi reset)"
    print $"(ansi cyan)══════════════════════════════════════════════════════════════(ansi reset)"
    print ""

    let dirty = (do { git status --porcelain } | complete)
    if (($dirty.stdout | str trim) | is-not-empty) {
        print $"(ansi red)Error:(ansi reset) working tree is dirty. Commit or stash changes before bumping a release."
        exit 1
    }

    let current_version = (open Cargo.toml | get workspace.package.version)
    print $"  Current version : (ansi yellow)($current_version)(ansi reset)"
    print $"  New version     : (ansi green)($new_version)(ansi reset)"
    print ""

    if $current_version == $new_version {
        print $"(ansi yellow)⚠(ansi reset) Version is already ($new_version). Nothing to do."
        exit 0
    }

    validate_version $new_version
    print $"(ansi green)✓(ansi reset) Version string validated."

    update_workspace_version $new_version
    update_internal_dep_version $new_version
    update_readme_badge $new_version
    update_mix_version $new_version

    print ""
    print $"(ansi cyan)── cargo fmt ───────────────────────────────────────────────(ansi reset)"
    run-external "cargo" "fmt" "--all"
    print $"(ansi green)✓(ansi reset) cargo fmt completed."

    print ""
    print $"(ansi cyan)── cargo clippy ────────────────────────────────────────────(ansi reset)"
    run-external "cargo" "clippy" "--workspace" "--all-targets" "--" "-D" "warnings"
    print $"(ansi green)✓(ansi reset) cargo clippy passed."

    print ""
    print $"(ansi cyan)── cargo test ──────────────────────────────────────────────(ansi reset)"
    run-external "cargo" "test" "--workspace"
    print $"(ansi green)✓(ansi reset) cargo test passed."

    print ""
    print $"(ansi cyan)── cargo update ────────────────────────────────────────────(ansi reset)"
    run-external "cargo" "update" "-p" "stem-mqtt-proto" "-p" "stem-mqtt-client" "-p" "stem-mqtt-broker"
    print $"(ansi green)✓(ansi reset) Cargo.lock updated."

    print ""
    print $"(ansi cyan)── Blood native archive ────────────────────────────────────(ansi reset)"
    # Stage 1 pins no archive, so this is a no-op. Once the package pins one, a source change makes
    # `--update` fail closed until the new bytes are published at a new write-once URL, because a
    # URL consumers pin must keep serving the same archive.
    run-external "nu" "scripts/ci/blood_native_archive.nu" "--update"

    print ""
    print $"(ansi cyan)── changelog ───────────────────────────────────────────────(ansi reset)"
    if (which git-cliff | is-not-empty) {
        run-external "git-cliff" "--output" "CHANGELOG.md" "--tag" $"v($new_version)"
        print $"(ansi green)✓(ansi reset) CHANGELOG.md updated via git-cliff."
    } else {
        print $"(ansi yellow)⚠(ansi reset) git-cliff not found — skipping changelog generation."
    }

    print ""
    print $"(ansi cyan)── git commit & tag ────────────────────────────────────────(ansi reset)"
    run-external "git" "add" "-A"
    run-external "git" "commit" "-m" $"chore: bump version to ($new_version)"
    run-external "git" "tag" "-a" $"v($new_version)" "-m" $"Release v($new_version)"
    print $"(ansi green)✓(ansi reset) Committed and tagged v($new_version)."

    print ""
    print $"(ansi green)══════════════════════════════════════════════════════════════(ansi reset)"
    print $"(ansi green)  stem-mqtt version bumped to ($new_version) 🚀(ansi reset)"
    print $"(ansi green)══════════════════════════════════════════════════════════════(ansi reset)"
    print ""
    print "  Next steps:"
    print $"    git push origin main --tags"
    print ""
}
