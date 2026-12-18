# Development (maintainers)

Build, test, CI and release workflow for working on this repository. Users don't need any of this — see the
[README](../README.md) and the [language guides](languages/README.md). Publishing is in [publishing.md](publishing.md).

Every task below is also a [`just`](https://github.com/casey/just) recipe —
run `just --list` for the full set (bindings, packaging, changelog, version
bumps, releases, multi-remote git push/pull, ...):

```sh
cargo build --workspace
cargo test  --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
```

Or run everything CI runs in one shot:

```sh
just check-all      # fmt + clippy + unused dependencies + test + doc + nu script tests
```

## Bindings, packages and CI

```sh
just install-bindgens          # the pinned third-party generators (scripts/bindings/spec.nu)
just test-bindings             # runtime-test every language (or: just test-bindings go java)
just package-verify-all        # compile + pack every publishable package, no upload
just ci-bindings               # all of the above, strict — what the Gitea CI runs
just clean-bindings            # remove generated artifacts and scratch dirs
just check-bindgen-updates     # are the pinned generators behind their upstream? (weekly in CI)
just ci-image                  # CI image with every toolchain + generator pre-installed
```

CI runs on Gitea (`.gitea/workflows/ci.yml`, Linux runner; also mirrored in
`.github/workflows/ci.yml`): fmt, clippy, test, doc, the nu tests, then one
`test-bindings-runtime` job per language, the Kotlin Gradle test, and one `test-packaging` job per
package. A weekly scheduled run catches upstream generator drift.

### Experimental macOS tests on Linux

GitHub's `test-darling` job cross-compiles Rust tests for `x86_64-apple-darwin`
with cargo-zigbuild and tries them on Linux with [Darling](https://github.com/darlinghq/darling).
This non-blocking trial explores faster feedback when macOS runners are queued; it
has not yet been verified on GitHub-hosted runners and does not replace the real
`macos-latest` test job. The job uploads its executable list, test output and
runner diagnostics as the `darling-trial-results` artifact, including when a
setup or build step fails. Darling's user namespaces and overlayfs requirements
may not be available on the runner.

Darling runs Intel (`x86_64`) macOS binaries, not Apple Silicon (`arm64`). Linux
filesystems are commonly case-sensitive, unlike default macOS volumes, and
Darling's emulated OS facilities such as kqueue and FSEvents can behave
differently from real macOS. Passing here does not establish macOS compatibility.
The Gitea test job is Linux-only and uses different runner setup; this trial is
not mirrored there.

## Nushell scripts

Deterministic release/CI plumbing (tag validation, version bump, changelog,
crates.io publish, quality gate) lives in `scripts/*.nu` as tested Nushell
scripts rather than ad-hoc shell in CI YAML — see
[`scripts/tests/`](../scripts/tests) (`nu scripts/tests/run_all.nu`, also
reachable as `just test-nu`).

## CI/CD

- **Gitea** (`.gitea/workflows/`) — the Linux runner that does the real work: `ci.yml` (fmt, clippy, tests,
  docs, nu tests, a runtime test and a package build per language, toolchain setup retried once on network
  flakes), `release.yml` (on a `vX.Y.Z` tag: broker binaries for Linux and Windows, Gitea release, then crates.io
  and every registry above), `deps-update.yml`.
- **GitHub** (`.github/workflows/`) — mirrors CI and adds what needs GitHub-hosted runners: macOS/iOS/Android
  builds, the Swift package, GitHub Packages, PyPI wheels for several platforms, and `publish-pubdev.yml`.

## Release process

```sh
just release <version>   # preflight + bump + quality gate + tag + push
```

See the [`justfile`](../justfile) for the multi-remote (GitHub + Gitea) workflow: `just bump`, `just release-all`,
`just sync-gitea`, `just migrate-gitea`, …

### Darling as the macOS stand-in

On pushes and pull requests the native `macos-latest` runner is skipped; `test-darling` (ubuntu-24.04) cross-compiles the `x86_64-apple-darwin` tests with cargo-zigbuild and runs them under Darling, single-threaded. The weekly schedule and manual (`workflow_dispatch`) runs still use the real macOS runner, which remains the authority for arm64 and kernel behaviour.

Known gaps live in `scripts/ci/darling_skip.toml` (each entry has a reason). Needs `ubuntu-24.04` and `kernel.apparmor_restrict_unprivileged_userns=0`. Details: the `mac-runner-darling` skill.
