# Changelog

All notable changes to this project will be documented in this file.

## [0.11.1] - 2027-01-02

### Notes

- **Blood installation:** Linux x86-64 users install the released package with
  `blood pkg add github:sorinirimies/stem-mqtt@v0.11.1 --path packages/blood/stem_mqtt --allow-ffi`
  and need no `LD_LIBRARY_PATH`, linker flag or local native build; Blood
  downloads, verifies and statically links the pinned native archive.
- **Pull-queue loss is observable:** a slow Blood or Rust puller can now read
  how many queued messages it lost (`dropped_messages`,
  `take_dropped_messages`) instead of inferring it. The counter is additive;
  delivery behaviour, ordering and the oldest-drop policy are unchanged.

### ✨ Features
- enable one-command Linux x86-64 Blood installation from a pinned native archive (#39)
- expose client pull-queue message loss through the Rust and Blood API (#40)
### 🔄 CI
- build and verify the plug-in native archive (#38)
- retain live Darling progress and avoid decision-queue emulator hang (#41)
### 🔧 Chores
- nightly dependency upgrade 2027-01-02
- document the released Blood bindings and installation (#37)
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.11.0...v0.11.1

## [0.11.0] - 2027-01-01

### Migration notes

- **MQTT 5 session persistence:** Set a nonzero Session Expiry Interval before the first CONNECT. `clean_start = false` alone requests resumption but does not keep a session after disconnect. Use a stable client ID and `clean_start = false` to resume. Broker policy may cap expiry.
- **Enhanced authentication:** Register a verifier or an exchange for MQTT 5 enhanced authentication. Automatic reconnect requires a new exchange per connection attempt; see the [client authentication guide](crates/mqtt-client/README.md).
- **Blood:** Use Blood 0.0.30 with the matching native facade. Linux custom-transport QoS 2 crash recovery is opt-in, requires explicit application acknowledgments, and may report an unknown outcome instead of replaying an uncertain publish. It does not guarantee exactly-once application processing.

### ✨ Features
- add Blood MQTT client, broker and codec bindings (#28)
- add opt-in Linux crash recovery for custom QoS 2 transports (#35)
### 🐛 Bug Fixes
- retain release artifacts for delayed reruns
- identify the RFC 6455 example nonce in the squashed Blood commit (#29)
- enforce MQTT 5 session expiry and reconnect-only retransmission (#34)
### 🔄 CI
- isolate flaky Darling test processes (#30)
- verify release artifacts and isolate recurring Darling stalls (#33)
### 🔧 Chores
- update Blood compiler gate to 0.0.30 (#32)
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.10.4...v0.11.0
## [0.10.4] - 2026-12-29
### 🐛 Bug Fixes
- map Cargo workspace paths inside Darling
- download Darling from its pinned release asset
- clean up Darling children after launcher exit
- pin docs nightly around asn1-rs regression
### 📚 Documentation
- show downloads per registry in the README
- one package table with version, downloads and docs
- per-package cached download badges, total over all languages, guide links
- skill renamed to mac-runner-darling
### 🔄 CI
- experimental run of the iOS test binaries on iDroid's ikernel
- run macOS tests under Darling on PRs (stand-in for scarce macOS runners) (#23)
- native macOS only on schedule and manual runs; pushes use Darling
- retry a Darling binary up to 3 times; flakes are logged as warnings
- kill a hung Darling binary and its children (24 min hang), with tests
- verify and auto-merge Darling release updates
- bump actions/upload-artifact from 4 to 7 (#24)
- bump actions/cache from 4 to 6 (#25)
- bump actions/download-artifact from 4 to 8 (#26)
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.10.3...v0.10.4
## [0.10.3] - 2026-12-14
### 🐛 Bug Fixes
- explicit ring provider for the rustls client config (builder() is deprecated); update deps
- use explicit ring provider, silence rustls deprecation
### 📚 Documentation
- add total crates.io downloads badge
- drop Hackage badge row
- drop per-crate download columns, show language registry badges
- restore language registry table without Hackage
- narrow the installation table
- mark all language bindings stable
- drop redundant status column, fold extra demos
- remove downloads column from registry table
- show language registries as badges, not a table
### 🔄 CI
- fix swift 6.1 url, dotnet invariant globalization in binding tests
- provide libxml2.so.2 for the Swift toolchain on Ubuntu 26.04
- also provide libicu74 for the Swift toolchain
- cancel superseded runs (concurrency group)
### 🔧 Chores
- dual license under MIT OR Apache-2.0
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.10.2...v0.10.3
## [0.10.2] - 2026-12-06
### 🔄 CI
- native-libs builds uniffi 0.32.2 for Java
### 🔧 Chores
- bump binding generators (csharp 0.12.1, dart, c 0.2.0, cpp 0.4.0, lua 0.2.0)
- keep c/cpp/lua generators at previous pins (new releases reject uniffi 0.32 metadata)
- move to uniffi 0.33; bump c/cpp/lua/zig generators; Java pinned to uniffi 0.32.2
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.10.1...v0.10.2
## [0.10.1] - 2026-12-06
### 🐛 Bug Fixes
- allow deprecated rustls ring::default_provider (signature schemes only)
### 🔄 CI
- mirror the default branch and tags to Codeberg
- skip the Git LFS pre-push check when mirroring to Codeberg
- dotnet invariant globalization in package job (no libicu on runner)
- install Swift 24.04 toolchain directly on Gitea (26.04 unsupported by setup-swift); cargo update
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.10.0...v0.10.1
## [0.10.0] - 2026-12-02
### ✨ Features
- tls_only, a broker with no plain listener **[BREAKING]**
### 🐛 Bug Fixes
- a read that a signal interrupts is not a broken connection
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.9.4...v0.10.0
## [0.9.4] - 2026-11-26
### 🐛 Bug Fixes
- ignore generated-code lint in pub package analysis
- repair package script copy lines
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.9.2...v0.9.4
## [0.9.2] - 2026-11-26
### 🧪 Testing
- drop haskell patch tests (patch removed)
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.9.1...v0.9.2
## [0.9.1] - 2026-11-25
### ✨ Features
- topic authorisation, certificate-bound client ids, message observer
### 🐛 Bug Fixes
- resolve nightly audit/deny findings (lettre, rusqlite, tokio, chrono ignore)
- update cookie/url/rustix for RUSTSEC-2026-0594, -0592, -0486
- lua smoke test drains callbacks before exit (teardown segfault)
- allow the TLS handshake the full ack timeout on connect
### 📚 Documentation
- restructure README features, merge install tables, move generator notes to docs
- add version and download badges for PyPI, npm, NuGet, Hex, RubyGems, pub.dev, Hackage, Maven
### 🔄 CI
- nightly dependency upgrade on GitHub, patch release when a requirement changes
- nightly upgrade stays within semver-compatible ranges
- open an issue when the nightly fails; fix header comment
- move the nightly failure notice into scripts/ci/notify_failure.nu
### 🧪 Testing
- de-flake pingresp test (ping interval raced the poll)
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.9.0...v0.9.1
## [0.9.0] - 2026-11-13
### ✨ Features
- optional rustls TLS transport, mqtts example and securing guide
- TLS demo tape and tls_broker example, shorter tapes, more TLS tests, READMEs
### 🐛 Bug Fixes
- redundant intra-doc link target
### 🔄 CI
- bump actions/setup-node from 4 to 7 (#19)
- bump actions/setup-go from 5 to 7 (#20)
- bump actions/setup-java from 4 to 6 (#21)
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.8.3...v0.9.0
## [0.8.3] - 2026-11-12
### ♻️  Refactor
- rename stem-mqtt-sync to stem-mqtt-client-blocking
### ✨ Features
- stem-mqtt-sync, a small blocking MQTT client built on stem-mqtt-proto
### 🔄 CI
- build and doc stem-mqtt-proto and stem-mqtt-client-blocking explicitly
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.8.1...v0.8.3
## [0.8.1] - 2026-11-11
### ✨ Features
- publish the Go module from a go/ subdirectory of this repo, and NuGet through trusted publishing
- split the MQTT wire codec into the new stem-mqtt-proto crate
### 🐛 Bug Fixes
- hold the Windows package back from npmjs.org so the main package publishes
- publish the Windows package as @greenspand/stem-mqtt-win32-x64-msvc
- bump the mqtt-proto dependency pin with the workspace version; test the old public paths
- include mqtt-proto in the pinned-UniFFI workspaces and the source bundles
### 📚 Documentation
- the codec lives in stem-mqtt-proto (READMEs, language guide, publishing order)
### 🔧 Chores
- drop the thiserror dependency that moved with the error type
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.8.0...v0.8.1
## [0.8.0] - 2026-11-09
### ✨ Features
- C, C++, Zig and Lua bindings, runtime-tested in CI
### 🐛 Bug Fixes
- finish npm releases that stopped half way, and only from GitHub
- name the Windows platform packages <name>-win32-<cpu>-msvc
- install the BEAM on Gitea without setup-beam
- install_beam.nu creates ~/.local/beam before moving into it
- log the bound port, and start the CLI test brokers on port 0
### 📦 Build
- uniffi-bindgen-lua 0.1.2, the release with the dispatcher fix
### 🔄 CI
- bump actions/checkout from 4 to 7 (#18)
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.7.0...v0.8.0
## [0.7.0] - 2026-11-08
### ✨ Features
- one npm package and one Maven jar per platform **[BREAKING]**
### 🐛 Bug Fixes
- give setup-beam ImageOS on the step for Gitea
### 🔄 CI
- build the native libraries in a reusable workflow
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.6.1...v0.7.0
## [0.6.1] - 2026-11-08
### 🐛 Bug Fixes
- resolve the gem path before gem build changes directory
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.6.0...v0.6.1
## [0.6.0] - 2026-11-08
### ✨ Features
- Elixir and Erlang through a Rustler NIF
- per-platform gems on rubygems.org
### 🐛 Bug Fixes
- treat crates.io's "already uploaded" as published
- no Rust test target for the NIF; keep it out of coverage
- exclude the NIF from every workspace test run
- install the gems' ffi dependency in the smoke test
### 🔄 CI
- precompiled NIFs and the stem_mqtt Hex package
- give setup-beam the OS it maps OTP builds from
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.5.0...v0.6.0
## [0.5.0] - 2026-11-07
### 🐛 Bug Fixes
- hold cargo-platform at 0.3.2 for the 1.90 MSRV
### 📦 Build
- move to UniFFI 0.32
### 🔄 CI
- only the newest release keeps its binaries
- MSRV check (1.90, without the demo dashboard) on GitHub and Gitea
- run the Swift runtime test on ubuntu-24.04
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.4.2...v0.5.0
## [0.4.2] - 2026-11-06
### 📚 Documentation
- PyPI pages show the Python guide, not the Rust crate README
### 🔄 CI
- install Nushell for the Swift build and the Dart SDK for staging Dart
- queue release runs instead of cancelling one mid-publish
- download archives to a file so curl retries a dropped transfer, instead of piping into tar
- GitHub also publishes the public registries (npmjs, NuGet, Maven Central, Hackage, Go), and can publish npm by hand
- GitHub Packages publishes only there, and Maven Central stages from an empty directory, so it gets only signed artifacts
- a version a registry already has counts as published, so a re-run reaches Maven Central
- a manual release can build from another ref (source), to re-publish with fixed CI
- publish_once passes the command's own flags through
- publish to PyPI with Trusted Publishing
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.4.1...v0.4.2
## [0.4.1] - 2026-11-05
### 🔄 CI
- retry the Nushell download in every GitHub job; stage the pub.dev package outside the checkout so its .gitignore does not hide it
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.4.0...v0.4.1
## [0.4.0] - 2026-11-05
### ♻️  Refactor
- edition 2024 and the shared lints; Debug on every public type; drop unused dependencies and dead_code allows
### 🐛 Bug Fixes
- check_publish shows the failing tests, not only cargo's summary
- build the bindings' cdylib/staticlib on demand so test builds never link a second tokio
- node generator gets a cdylib stub manifest; generation builds the staticlib Haskell packaging copies
### 📦 Build
- Nushell-only scripts (binary check ported from Python), secrets scan, unused-dependency gate
### 🔄 CI
- bump peter-evans/create-pull-request from 7 to 8 (#17)
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.3.9...v0.4.0
## [0.3.9] - 2026-11-01
### 🐛 Bug Fixes
- bump rustls to 0.23.46 (RUSTSEC-2026-0346..0349)
- re-clone bindgen source when cached clone is corrupt
- upgrade tokio-tungstenite to 0.30 (Bytes payloads, WebSocketConfig builder)
- resolve rustls-webpki/webpki-roots advisories; add tests, unwrap guard, coverage gate, audit self-heal
- send will delay interval in CONNECT; add wire-level, failure-path and unit tests (97.8% coverage)
### 🔄 CI
- prebuilt Nushell, cargo-deny + cargo-audit security workflow
- retry rustup install to survive flaky network
- retrigger (transient github.com DNS failure on runner)
- auto-merge major GitHub Actions bumps when CI passes
- bump gradle/actions from 4 to 5 (#2)
- drop Approve PR step (Actions cannot approve PRs)
- bump actions/setup-java from 4 to 5 (#5)
- bump actions/upload-artifact from 4 to 7 (#4)
- bump actions/setup-python from 5 to 7 (#3)
- bump dependabot/fetch-metadata from 2 to 3 (#1)
- retry nushell download (runner DNS flake)
- bump actions/setup-go from 5 to 7 (#6)
- bump actions/download-artifact from 4 to 8 (#7)
- bump gradle/actions from 4 to 6 (#11)
- bump actions/setup-node from 4 to 7 (#9)
- nightly merges lockfile-only updates; bump + release only when a Cargo.toml requirement changes
- bump actions/cache from 4 to 6 (#12)
- bump softprops/action-gh-release from 2 to 3 (#13)
- bump actions/checkout from 4 to 7 (#14)
- bump actions/setup-java from 5 to 6 (#15)
- import broker QoS from its defining module in smoke test
- bump swift-actions/setup-swift from 2 to 3 (#16)
### 🔧 Chores
- skip unconfigured remotes in *-all recipes
- push/pull current branch instead of hardcoded main
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.3.8...v0.3.9
## [0.3.8] - 2026-10-14
### 🔄 CI
- split fuzz into own workflow; add audit & fuzz badges to README
- cache Dart SDK (trimmed) instead of setup-dart; fail fast on stalled download
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.3.6...v0.3.8
## [0.3.6] - 2026-10-12
### 🔧 Chores
- don't require PYPI_API_TOKEN in release preflight (PyPI job skips itself when unset)
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.3.5...v0.3.6
## [0.3.5] - 2026-10-12
### ✨ Features
- accept SONATYPE_TOKEN (Portal settings.xml snippet, user:pass or bearer) for Maven Central
- skip the Maven Central upload when the versions are already published (GitHub + Gitea can both release)
### 🔄 CI
- publish Kotlin/JVM to Maven Central from GitHub too, via the shared Nushell script and SONATYPE_TOKEN
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.3.4...v0.3.5
## [0.3.4] - 2026-10-12
### ⚡ Performance
- Arc'd index entries, borrow-based fan_out, RwLock retain store with exact-topic fast path; add fan_out tests
- single-buffer packet encode, shared QoS0 frames, strict SUBACK/NUL handling found by fuzzing, new fuzz targets and CI, inner/ws tests
### ✨ Features
- pull-style auth queue for Dart/Haskell (next_auth_request/resolve_auth_request, fails closed); Criterion benches for codec, topic matching, fan-out, index
### 🐛 Bug Fixes
- bound topic depth (stack overflow), inbound QoS2, subscriptions; validate will topic
- fail-closed auth without a provider, outbound byte budget, pre-CONNECT socket cap, reserved $ topics, stop race; client QoS2 cap and keep-alive during callbacks; CI secrets via env, pin Go in Gitea CI **[BREAKING]**
- drop [[bench]] tables from bundled Rust sources (Dart/Haskell builds); fix private intra-doc link
- use str downcase again — str lowercase doesn't exist before nu 0.114 and broke test-nu on older nu
### 📚 Documentation
- move the publishing section out of the README into docs/publishing.md (maintainers)
- move Development, CI/CD and Release process out of the README into docs/development.md
### 🔄 CI
- add cargo-audit workflow and just audit recipe
- pin Go to 1.24.x for runtime-go job
- run nightly
- verify Go after setup with go.dev fallback; fix Dart/Haskell smoke tests and docs for fail-closed auth
### 🔧 Chores
- use str lowercase (nu 0.114+) and require it in _check-nu
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.3.3...v0.3.4
## [0.3.3] - 2026-10-09
### ✨ Features
- publish stem-mqtt (client + broker) to npmjs.org with multi-platform prebuilds
### 🔄 CI
- dispatchable npm publish workflow; public registries use the GitHub owner, not the Gitea user
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.3.2...v0.3.3
## [0.3.2] - 2026-10-06
### ♻️  Refactor
- own QoS enum so every binding is self-contained (no cross-crate external types) **[BREAKING]**
### ✨ Features
- pull-style delivery, subscription index, shared subscriptions, session expiry, MQTT 5 enhanced auth; fix varint overflow
- Swift runtime test, generator update checker, Gitea package target, Gitea/GitHub registry endpoints
- one binding solution per language, client and broker everywhere **[BREAKING]**
- public registries — Maven Central, Hackage, pub.dev, npmjs, NuGet.org, PyPI, Go modules
### 🐛 Bug Fixes
- bound enhanced-auth exchanges, skip event allocation when unpolled; drop rustls-pemfile and update rustls (RUSTSEC-2026-0285); broad unit/CLI tests
- link the Rust archive with -l so GNU ld resolves it (undefined ffi_*_rust_future_* on Linux)
### 💄 Style
- cargo fmt
### 📚 Documentation
- Haskell upstream PR, manual GitHub Packages publish workflow, CI image Dockerfile, docs for new features
- README, packaging and crate docs for new features, Gitea publishing, CI image, fuzzing
- rewrite README (Rust first, all languages, public registries, crates.io badges); new tapes + examples for shared subscriptions, retained/will and auth
- preview GIFs one per section instead of a grid
- detailed per-language guides (docs/languages) with tested quick starts; fix Java jar native loading
### 🔄 CI
- Swift runtime job, generator cache, weekly update/audit jobs, Gitea package publishing on release
- publish Kotlin (JVM) and Python wheels to Gitea registries; document publish coverage
- retry toolchain setup steps once (runner network to CDNs is flaky: EHOSTUNREACH on setup-java)
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.3.1...v0.3.2
## [0.3.1] - 2026-10-02
### 🐛 Bug Fixes
- retry rustup and cap parallelism for binding jobs; install aarch64 libc headers for the cross build
- install Gradle directly on Gitea (setup-gradle action cannot be resolved there)
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.3.0...v0.3.1
## [0.3.0] - 2026-10-02
### ✨ Features
- harden client and broker — session takeover race, packet limits, bounded queues, half-open detection; uniffi 0.31 **[BREAKING]**
- Go, C#, Java, Dart, Node and Haskell bindings with nushell tooling and per-language runtime tests
### 🐛 Bug Fixes
- validate packaged broker executables
- gate deps-update on Cargo.lock only, add permissions, drop auto-release
### 📚 Documentation
- document bindings, limits, GitHub Packages and the new CI
### 🔄 CI
- run binding runtime tests and package builds on Gitea and GitHub, publish to GitHub Packages on release
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.2.3...v0.3.0
## [0.2.3] - 2026-09-07
### ✨ Features
- real QoS 1/2 redelivery instead of send-once-and-hope
- real QoS 1/2 redelivery + fix spurious immediate keep-alive ping
- opt-in auto-reconnect with backoff + subscription replay
- TLS support (client + broker), pure-Rust rustls, incl. mutual TLS
- prepare multi-language MQTT 0.2.3 release
### 🐛 Bug Fixes
- preserve UniFFI metadata across Linux packaging
- define ARM architecture for cross-compiled ring
### 🔧 Chores
- remove project-local skill copy
- update changelog for v0.2.3
### 🧪 Testing
- cover session resumption, retained-clear, max_clients
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.2.2...v0.2.3
## [0.2.2] - 2026-08-05
### 🐛 Bug Fixes
- rename published packages to stem-mqtt-client / stem-mqtt-broker
### 📚 Documentation
- add per-language installation instructions, fix stale layout docs
### 🔧 Chores
- update Package.swift for v0.2.1
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.2.1...v0.2.2
## [0.2.1] - 2026-08-04
### 🐛 Bug Fixes
- npm publish was crashing, crates.io publish was silently a no-op
### 🔧 Chores
- update Package.swift for v0.2.0
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.2.0...v0.2.1
## [0.2.0] - 2026-08-04
### ♻️  Refactor
- break down broker god-object and monolithic client into cohesive modules
### ✨ Features
- real iOS device/simulator support + Android AAR
### 🐛 Bug Fixes
- silence broker tracing + job-control noise in pub-sub-demo.gif
- unblock the release quality gate on current Nushell + rustdoc
### 📚 Documentation
- add VHS demo GIF preview to README, track *.gif via git-lfs
- add stem-mqtt-development pi skill (.pi/skills/)
- restructure stem-mqtt-development skill with references/ subfolder
- add VHS demos for MQTT versions, topic wildcards, long-lived connections
### 🔧 Chores
- add VHS demo-tape recipes (sync from gitkraft justfile)
**Full Changelog**: https://github.com/sorinirimies/stem-mqtt/compare/v0.1.0...v0.2.0
## [0.1.0] - 2026-08-03
### ✨ Features
- initial stem-mqtt workspace — MQTT client/broker, docs, tests, CI/CD
- Node.js/TypeScript bindings (napi-rs) + multi-platform mqtt-client artifacts
- MQTT-over-WebSocket support + browser demo + Docker/Kubernetes
### 🔄 CI
- fix flaky test-node broker startup (pre-build + port poll)
