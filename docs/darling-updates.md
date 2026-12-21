# Updating the Darling toolchain

Darling runs SDK-free Intel macOS tests inside a pinned Docker image. It does not replace native macOS CI. The Dockerfile belongs to this repository; no runner-wide toolchain update is needed.

GitHub's weekly **Darling toolchain update** workflow (also manually runnable on
`main`) checks all pins and automatically updates the Darling release asset URL
and archive checksum together. The Docker build downloads that pinned URL directly
and verifies the checksum before extraction. It does not use GitHub's rate-limited
release metadata API; only the updater needs release metadata. The updater rebuilds
the image and runs the normal Darling suite on a disposable GitHub-hosted runner. Only a passing candidate gets a PR with squash auto-merge
enabled; branch protection still applies. The publish job uses the repository's
`GH_PAT` secret to trigger normal PR CI. The Docker job has no PAT. Other
versions and the skip list are not auto-updated.

The test runner cleans up the launcher's process group after a normal exit as well
as on timeout, so guest children in that group cannot leak into subsequent runs.
This was verified with a local fake launcher, not with Darling itself. It is not a
confirmed fix for the blocking-client TLS stalls in run `50647793244`: those
need a hosted Darling reproduction, with the three stalled tests exercised without
additional skips, before its effect can be established. Native macOS still covers
those tests.

Gitea CI is Linux-only and does not run Darling or a second Darling updater.
Gitea copies receive pin changes when synced from GitHub.

For a manual toolchain change or skip-list review:

1. Run `nu scripts/ci/darling_update.nu check` to see available updates.
2. On a trusted Linux Docker host, run `nu scripts/ci/darling_update.nu verify` and save the printed logs directory.
3. Run `nu scripts/ci/darling_update.nu apply --only darling` for a Darling-only update (omit `--only` to update all eligible pins). Review the changed versions and checksums.
4. Run `nu scripts/ci/darling_update.nu verify --baseline <log-dir>`. Review new failures and skipped tests that now pass; the updater never edits the skip list. Keep the image's Nushell pin aligned with CI.

Verification starts a privileged Docker container. Use a disposable hosted runner for public PR jobs, never a persistent private host.
