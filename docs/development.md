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

### Darling as the macOS stand-in

GitHub's blocking `test-darling` job cross-compiles Rust tests for
`x86_64-apple-darwin` with cargo-zigbuild and runs them single-threaded under
[Darling](https://github.com/darlinghq/darling) in a pinned Docker image on
`ubuntu-24.04`. It provides broad macOS-target coverage on all GitHub CI events,
including manual dispatch. Gitea CI remains Linux-only.

Darling cannot reliably unwind the intentional verifier and authentication
factory callback panics in `robustness_panic`; the hosted Darling run
`53084616282` reproduced both failures. Of these new regressions, only the two
named panic cases are filtered from Darling. The combined factory regression
remains intact, and a separate nonpanic refusal/static-conflict regression
still runs under Darling. Every pull request and push to main, master or develop also runs the unfiltered panic binary as a blocking job on the
standard GitHub-hosted `macos-latest` runner; the job checks both test names
are present before running it. This targeted native job does not cover the
other Darling exceptions. Public-repository hosted runners are free under
GitHub's standard runner policy; repository visibility and billing settings
are not changed by this workflow.

In run `53143943300`, Darling timed out three times even with the Will
callback/restart test isolated, and could not unwind the intentional mutex
poison in the owner-ID test. These two named cases also run in the mandatory
native macOS job, with exact discovery and one-test result checks. The owner-ID
concurrency, uniqueness, and exhaustion assertions remain a separate test
that still runs under Darling and on Linux; the Will restart assertions are
unchanged and also run on Linux. Other Darling exclusions are not covered by
this targeted native job.

The smoke step creates and checks the workspace symlink **inside Darling** before
running tests. Cargo embeds absolute workspace paths in `CARGO_BIN_EXE_*`, which
the broker CLI tests use to spawn the binary. Darling exposes the container's
files under `/Volumes/SystemRoot`; writing to the overlay's upper directory
from Linux after startup can leave the symlink invisible to the guest. Build,
smoke, and test diagnostics are uploaded as `darling-trial-results`.

Hosted runs `53086180911`, `53089842591`, and `53117194458` showed intermittent
exits or hangs at varying points in the broker wire, blocking-client unit and
TLS, and async client authentication suites. The earlier TLS attempt and a
later broker-wire attempt also reported OS error 22 while locking a Rust mutex;
the artifact alone does not identify its cause. Those suites are discovered
with the existing Darling skip arguments and run one exact libtest case per
fresh process; failed attempts and retries remain in the artifact. Discovery failures, empty,
repeated, or incomplete listings, and an exact invocation that does not report
one passed case fail the job. No additional cases are skipped. Runs `53148774919`
and `53153682045` needed retries after the async client decision-queue
concurrency test stalled, and runs `53146738477` and `53148774919` needed
retries after broker integration tests stalled at different points. The async
client unit and broker integration binaries therefore also use per-test
processes with no new exclusions. Each discovery and test runs once in these
two suites: the job fails on the first failure rather than retrying cases
independently and potentially masking multiple suite failures. Retry limits
for the other suites are unchanged. An already-isolated blocking TLS test
also timed out once in `53146738477` and remains enabled;
isolation does not guarantee a cure. This limits cross-test process
contamination but does not establish the underlying cause or prove Darling's
emulator behavior matches native macOS. The existing native macOS panic job
and other Darling exceptions are unchanged.

### Darling loses timer-only worker wakes

Run `53261443710` stalled the broker takeover test and the async client
decision-queue concurrency test. Both were reproduced locally in the pinned
Darling image, and the cause is the emulator, not a deadlock in this code: a
multi-thread runtime built with `enable_all()` hangs on its first timer-only
park, while the same workload parked with `enable_time()` alone, or on a
current-thread runtime, completes every time. Darling translates the kqueue
wakeup into `poll`, and the parked worker's deadline is lost, so a wait that
only a timer can end never returns; waits that end on socket readiness or a
futex wake are unaffected. Linux runs the same binaries without a single
stall, and the stalled decision-queue case leaves the queue empty with all 64
decisions admitted, pulled, resolved and joined.

Tests must therefore not rely on a timer as the only way out of an idle
runtime. The decision-queue concurrency test keeps its four worker threads and
every assertion but builds its runtime with `enable_time()` only, since it
opens no socket. Timed waits inside a socket-owning multi-thread runtime stay
the residual risk for the broker takeover case; that case remains enabled
under Darling and on Linux, and its own liveness assertions were unchanged.

Known gaps live in [`scripts/ci/darling_skip.toml`](../scripts/ci/darling_skip.toml).
The targeted native job does not establish broad Apple Silicon or native macOS
filesystem and kernel coverage; test those separately when needed. See [Darling toolchain updates](darling-updates.md)
for image upkeep.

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

GitHub release build artifacts are retained for 30 days to support delayed job reruns.
After they expire, rerun the complete workflow to rebuild artifacts; rerunning only a
failed consumer cannot restore them. A manual release can select a fixed `source` ref
while retaining the original tag, provided the workspace version still matches.
