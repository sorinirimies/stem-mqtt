# Publishing (maintainers)

How the packages get to their registries. This is release plumbing, not something users need — the
user-facing install instructions are in the [README](../README.md#installation) and the
[language guides](languages/README.md).

```sh
nu scripts/publish_packages.nu stage <language>                       # bindings + native libs -> dist/<language>
nu scripts/publish_packages.nu publish <language> <version> --dry-run  # print the plan; --target github|gitea|public
```

## Public registries

The release workflows publish to the indexes people install from (`--target public`); a version the other
host published first counts as done. npm and Maven Central go out from GitHub only: their packages are one per
platform (`--natives`), and only GitHub's release builds every platform's libraries (`native-libs.yml`).
Each job needs its own repository secret and **skips quietly without it**:

| Language | Registry | Package | Secret(s) | Notes |
| --- | --- | --- | --- | --- |
| Rust | crates.io | `stem-mqtt-proto`, `stem-mqtt-client`, `stem-mqtt-broker`, `stem-mqtt-client-blocking` | `CRATES_IO_TOKEN` | in that order: each depends on the crates before it (the sync crate's tests use the client and the broker; `just publish`) |
| Python | PyPI | `stem-mqtt-client`, `stem-mqtt-broker` | PyPI trusted publishing (`pypi` environment) | GitHub release workflow; platform wheels are tested before publication |
| Node.js | npmjs.org | `stem-mqtt` | `NPM_TOKEN` | granular token with *bypass 2FA*; plus `stem-mqtt-<platform>` packages, published first |
| C# | NuGet.org | `StemMqtt` | repository variable `NUGET_USER` (trusted publishing), or `NUGET_API_KEY` | trusted publishing: nuget.org → account → Trusted Publishing: owner, repository `stem-mqtt`, workflow `release.yml` |
| Kotlin / Java | Maven Central | `io.github.<owner>.stemmqtt:stem-mqtt-kotlin` / `…-java` | `SONATYPE_TOKEN` (the Portal's `settings.xml` snippet, pasted as is; set on both GitHub and Gitea) or `MAVEN_CENTRAL_USERNAME` + `MAVEN_CENTRAL_PASSWORD`, `SIGNING_KEY`, `SIGNING_PASSWORD` | verify the `io.github.<owner>` namespace first |
| Haskell | Hackage | `stem-mqtt` | `HACKAGE_TOKEN` | source package, builds the bundled Rust with `cargo` |
| Dart | pub.dev | `stem_mqtt` | — (OIDC) | from GitHub Actions (`publish-pubdev.yml`); first release by hand |
| Go | Go modules | `github.com/<owner>/stem-mqtt/go` | none (`GITHUB_TOKEN`) | tags `go/v<version>` on a commit holding only the generated module; no separate repository |
| Swift | — | release asset (XCFrameworks) | — | needs macOS |

The Haskell and Dart packages are exactly what their runtime tests exercise. npm and Maven carry every
platform the release builds (Linux x86_64 and aarch64, macOS x86_64 and arm64, Windows x86_64), one package or
classifier jar each. The C#, Kotlin and Go packages bundle or expect native libraries only for Linux x86_64;
other platforms use the release assets or a source build. `publish-npm.yml` publishes npm without a release. Maven Central and Hackage releases cannot
be deleted — read the job logs of the first release.

## GitHub release artifacts and reruns

The release workflow builds a Linux x86-64 Blood facade from the validated
release source SHA, runs independent Blood Path and Git consumers against that
release-profile library, and attaches `libmqtt_blood_facade.so`, its SHA-256
file, `blood-facade-source.txt`, and `blood-facade-glibc.txt` to the GitHub release.
It also builds the static `libmqtt_blood_facade-linux-x64.tar.gz` that
`Ffi.archives` fetches, in the digest-pinned builder image, and installs *that
tarball* as a dependency in a stripped environment (empty `BLOOD_PKG_CACHE`, no
`LD_LIBRARY_PATH`, `LIBRARY_PATH`, `LD_RUN_PATH`, `BLOOD_DIRECT_CC`, `BLOOD_CC`)
before uploading it.

**Adding a Blood facade method requires a refreshed native archive.** The
static archive is built from the facade crate, so any new `#[uniffi::export]`
changes its bytes while the manifest pin (`blood-native-v1`) stays immutable.
After such a change, regenerate the package, run the strict Blood gate, then
build and publish a new archive tag and re-pin it with
`scripts/ci/blood_native_archive.nu --update --url <published URL>` in the same
release that advertises the new method. Until then `just check-blood-archive`
reports the expected mismatch and `verify_release_publish.nu` refuses the
upload.

Before publishing, prove the *new* archive end to end without waiting for the
URL: `nu scripts/ci/blood_plugin_smoke.nu --archive target/blood-native/libmqtt_blood_facade-linux-x64.tar.gz`
serves the freshly built bytes from a throwaway HTTPS mirror, rewrites a
throwaway Git mirror's pin, and runs the consumer suite in a stripped shell (no
`LD_LIBRARY_PATH`, `LIBRARY_PATH`, `LD_RUN_PATH`, `BLOOD_DIRECT_LD` or
`BLOOD_CC`, empty package cache). A consumer that imports the new methods must
pass there before the public pin changes; after re-pinning, the same check runs
against the real URL with `nu scripts/test_blood_plugin.nu --tag <tag>`.

**Release assets are write-once for consumers.** A Blood package pins an archive
URL by SHA-256, so replacing an asset breaks everyone pinned to it. Before the
upload, `scripts/ci/verify_release_publish.nu` reads `package.blood` **at the
tag** (never from an override checkout) and refuses when the built archive
disagrees with the pinned digest, or when an asset of the same name already
exists with different bytes or without a recorded digest. A manual
`workflow_dispatch` source override therefore cannot publish bytes the tag does
not pin. Changing the archive bytes requires a new, already-published URL
(`blood_native_archive.nu --update --url ...`); a version bump alone only
re-pins when the bytes are identical, and is a no-op while no archive is pinned.

The upload step itself cannot overwrite: `action-gh-release` runs with
`overwrite_files: false`, and when the guard proves the release already holds
these exact bytes the step is skipped altogether, so a rerun is idempotent
instead of destructive. After the upload a second step re-reads the live assets
(`verify_release_assets_live.nu`) and every registry job depends on it, so an
asset changed between the check and the upload still stops the release.

**pub.dev** is the one registry outside `release.yml` (it needs the tag push for
OIDC), so `publish-pubdev.yml` resolves the tag it is about to publish (peeling an
annotated tag to its commit) and then waits for the `release.yml` run for **that
tag and commit**; it fails when that run did not succeed. A manual dispatch must
name a version whose tag already exists, and the resolved version must match the
tag. A commit-only lookup would be wrong: two tags can point at one commit, so an
older tag's success could unlock this tag's version. Every other registry job
already depends on `release`.

**The native archive is published by hand, once per ABI.**
`scripts/ci/publish_blood_native.nu --tag blood-native-vN --archive <file>
--source-sha <commit>` is a dry run that prints the plan; `--execute` creates a
draft release, uploads only absent assets through the release's `upload_url` on
`uploads.github.com` with a content type and the raw file body, accepts an
existing asset solely when its state is `uploaded` and its digest matches,
re-reads instead of retrying on a duplicate-name response, publishes the draft,
and finally downloads the public URL to confirm the digest — including on a
rerun that finds everything already published, since an earlier attempt may have
published the draft and failed exactly that download. It resumes an
interrupted draft by listing releases (drafts are invisible to
`releases/tags/{tag}`), refuses when the tag does not point at `--source-sha`,
and has no delete or clobber path. A dry run writes nothing at all: a wrong
checksum sidecar is reported, not rewritten. Only after that download check does
`blood_native_archive.nu --enable --url <URL>` pin it in the manifest.
The glibc manifest is the highest GLIBC symbol or known ABI requirement of the ELF, not
a guarantee of compatibility with any particular distribution. The source
revision, checksum and glibc manifest are checked again after artifact download,
before release upload.
The checksum detects corruption, not substitution of both asset and checksum.
Older Blood assets and Hex NIFs are retained by release pruning.

Python wheel tests and PyPI publication require the named client and broker
artifacts for each platform. If a delayed failed-job rerun reports a missing
artifact, rerun **all** jobs (or start a new release run with the intended
validated source); a failed-job-only rerun cannot recreate artifacts from jobs
that are not rerun. Check the existing release and registry state before
retrying any publication. A successful dry run is not a registry publish.

## Project registries

Besides the public indexes, every language also goes to GitHub Packages (Maven, npm, NuGet, and OCI bundles
on `ghcr.io` for Go, Dart and Haskell) and/or your Gitea instance's own registries
(`--target gitea --base-url http://host:3000`, secret `PACKAGES_TOKEN` with `write:package`). Kotlin's Android AAR
and the Swift XCFrameworks need the GitHub workflow (NDK / macOS). A manual workflow
(`.github/workflows/publish-packages.yml`) dry-runs or publishes a throw-away version such as `0.0.0-rc.1`
without cutting a release. See [`packaging/README.md`](../packaging/README.md) for the artifact layout.
