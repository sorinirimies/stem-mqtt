# Updating the Darling toolchain

Darling runs SDK-free Intel macOS tests inside a pinned Docker image. It does not replace native macOS CI. The Dockerfile belongs to this repository; no runner-wide toolchain update is needed.

1. Run `nu scripts/ci/darling_update.nu check` to see available updates. The weekly workflow reports changes without applying them.
2. On a trusted Linux Docker host, run `nu scripts/ci/darling_update.nu verify` and save the printed logs directory.
3. Run `nu scripts/ci/darling_update.nu apply --only darling` for a Darling-only update (omit `--only` to update all eligible pins). Review the changed versions and checksums.
4. Run `nu scripts/ci/darling_update.nu verify --baseline <log-dir>`. Review new failures and skipped tests that now pass; the updater never edits the skip list. Keep the image's Nushell pin aligned with CI.

Verification starts a privileged Docker container. Use a disposable hosted runner for public PR jobs, never a persistent private host.
