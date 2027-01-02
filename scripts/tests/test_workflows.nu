use std/assert
use runner.nu *

def root [] { $env.CURRENT_FILE | path dirname | path join ".." ".." }

def workflows [] {
    [".github" ".gitea"] | each {|h| glob (root | path join $h "workflows" "*.yml") } | flatten
}

def runs [wf: string] {
    open $wf | get jobs | values | each {|j| $j.steps? | default [] | each {|s| $s.run? | default "" } } | flatten
}

# Regression: setup-beam on Gitea installed the ubuntu-20.04 OTP, whatever ImageOS the
# workflow set (job env, then step env: the act runner forces ubuntu20), and :crypto
# failed on the runner's OpenSSL 3. Gitea installs the BEAM with install_beam.nu.
def "test workflows: gitea installs the beam without setup-beam" [] {
    let steps = (open (root | path join .gitea workflows ci.yml)).jobs.test-elixir.steps
    assert not ($steps | any {|s| ($s.uses? | default "") | str starts-with "erlef/setup-beam" })
    let install = ($steps | where {|s| ($s.run? | default "") == "nu scripts/ci/install_beam.nu" })
    assert equal ($install | length) 1
    let names = ($steps | each {|s| $s.run? | default "" })
    assert (($names | enumerate | where item == "nu scripts/ci/install_beam.nu" | first).index < ($names | enumerate | where item == "nu scripts/ci/elixir.nu test" | first).index)
}

# A GitHub 504 on the Nushell download failed whole CI and release runs (v0.4.0).
def "test workflows: the nushell download retries and never pipes into tar" [] {
    for wf in (workflows) {
        for r in (runs $wf | where {|r| $r | str contains "nushell/nushell/releases/download" }) {
            assert not ($r =~ 'releases/download/\S+ \| tar') $"($wf): curl | tar has no retry"
            assert ($r | str contains "--retry-all-errors") $"($wf): the download does not retry"
            assert ($r | str contains "for attempt in") $"($wf): the download is tried once"
        }
    }
}

# dart pub honours the repo's .gitignore: a package staged under the ignored dist/
# publishes empty ("The pubspec is hidden").
def "test workflows: pub.dev stages the dart package outside the checkout" [] {
    let wf = root | path join .github workflows publish-pubdev.yml
    let steps = (open $wf).jobs.publish.steps
    let stage = $steps | where {|s| ($s.run? | default "") | str contains "publish_packages.nu stage dart" } | first
    assert ($stage.run | str contains "--out \"${{ runner.temp }}/dart\"")
    assert (runs $wf | all {|r| not ($r | str contains "dist/dart") })
    let validate = $steps | where name? == Validate | first
    assert equal $validate.working-directory "${{ runner.temp }}/dart/pub"
}

# A job that runs nu (directly or through a script that calls it) must install it:
# build-swift ran build_xcframework.sh without it ("nu: command not found", v0.4.0).
def "test workflows: every job that runs nu installs it" [] {
    for wf in (workflows) {
        for job in (open $wf | get jobs | transpose name job) {
            let steps = $job.job.steps? | default []
            let cmds = $steps | each {|s| $s.run? | default "" }
            let scripts = $cmds | each {|c| $c | parse --regex '(?P<p>\./[\w./-]+\.sh)' | get p } | flatten
            let via_script = $scripts | any {|p| (root | path join $p | path exists) and ((open --raw (root | path join $p)) =~ '(?m)^\s*nu\s') }
            let direct = $cmds | any {|c| $c =~ '(?m)(^|[;&|]\s*)nu\s' }
            if $direct or $via_script {
                let installs = $steps | any {|s| (($s.uses? | default "") | str contains "setup-nu") or (($s.name? | default "") | str starts-with "Install Nushell") }
                assert $installs $"($wf | path basename) job ($job.name) runs nu without installing it"
            }
        }
    }
}

# The dart runtime test needs the Dart SDK ("skipped: dart not found" failed v0.4.0).
def "test workflows: staging dart installs the dart sdk" [] {
    let steps = (open (root | path join .github workflows release.yml)).jobs.stage-packages.steps
    let dart = $steps | where {|s| ($s.uses? | default "") | str starts-with "dart-lang/setup-dart" }
    assert ($dart | is-not-empty)
    assert equal ($dart | first | get if) "matrix.language == 'dart'"
}

# Regression: rerunning v0.10.4 after one day lost every Python wheel artifact.
def "test workflows: release artifacts survive delayed reruns" [] {
    let jobs = (open (root | path join .github workflows release.yml)).jobs
    let uploads = $jobs | values | each {|j| $j.steps? | default [] } | flatten | where {|s| ($s.uses? | default "") starts-with "actions/upload-artifact@" }
    assert ($uploads | is-not-empty)
    for upload in $uploads {
        let days = $upload.with?.retention-days? | default 90
        assert ($days >= 30) $"release artifact ($upload.with.name? | default 'unnamed') expires before delayed reruns"
    }
}

# A newer release run cancelled v0.4.1 mid-run; releases queue instead.
def "test workflows: releases are never cancelled" [] {
    for wf in (workflows | where {|p| ($p | path basename) == "release.yml" }) {
        assert equal ((open $wf).concurrency.cancel-in-progress) false $"($wf) cancels a release"
    }
}

# Either host publishes to the public registries (npmjs, NuGet, Maven Central, Hackage,
# Go): only Gitea's release did, and GitHub-only tags never reached npm (v0.4.1).
# Both hosts publish the public registries, except npm and Maven: their packages are one
# per platform, and only GitHub builds every platform's libraries (Gitea's v0.7.0 release
# would have published Linux-only packages had it been first).
def "test workflows: both hosts publish the public registries, npm and maven from github only" [] {
    let matrix = {|h| (open (root | path join $h workflows release.yml)).jobs.publish-public.strategy.matrix.language }
    let github = (do $matrix .github)
    assert equal (do $matrix .gitea) ($github | where $it not-in [node java])
    assert ("node" in $github and "java" in $github)
    assert not (root | path join .gitea workflows publish-npm.yml | path exists)
    let npm = (open (root | path join .github workflows publish-npm.yml))
    assert ($npm.jobs.build-native-libs.uses | str ends-with "native-libs.yml")
    assert ($npm.jobs.publish.steps | any {|s| ($s.run? | default "") | str contains "--natives native-libs" })
}

# Regression: on Linux, `cargo test --workspace --all-targets` failed to link a
# test executable for the NIF (undefined enif_* symbols).
def "test workflows: workspace tests exclude the nif" [] {
    let files = [.github/workflows/ci.yml .gitea/workflows/ci.yml .gitea/workflows/deps-update.yml justfile scripts/ci/quality_gate.nu scripts/check_publish.nu]
    for f in $files {
        let lines = open --raw (root | path join $f) | lines | where {|l| $l =~ 'cargo test --workspace' and $l !~ 'name:|print' }
        for l in $lines {
            assert ($l | str contains "--exclude stem_mqtt_nif") $"($f): ($l | str trim)"
        }
    }
}

# The per-platform native libraries are built after the release (the release attaches every
# artifact that exists when it runs), for every target ruby_gem.nu and native_libs.nu map,
# and for every UniFFI release a per-platform package (Ruby, npm, Maven) is built against.
def "test workflows: native libraries follow the release and cover every platform" [] {
    use ../ci/ruby_gem.nu [PLATFORMS]
    use ../ci/native_libs.nu [TARGETS]
    use ../bindings/spec.nu [spec-for]
    let gh = (open (root | path join .github workflows release.yml)).jobs
    assert ("release" in $gh.build-native-libs.needs) "native library artifacts would be attached to the release"
    assert equal $gh.build-native-libs.uses "./.github/workflows/native-libs.yml"
    let job = (open (root | path join .github workflows native-libs.yml)).jobs.build
    assert equal ($job.strategy.matrix.target | sort) ($PLATFORMS | columns | sort)
    assert equal ($job.strategy.matrix.target | sort) ($TARGETS | columns | sort)
    assert equal ($job.strategy.matrix.include | get target | sort) ($TARGETS | columns | sort)
    let needed = ([ruby java node] | each { |l| (spec-for $l).uniffi } | uniq | sort)
    assert equal ($job.strategy.matrix.uniffi | sort) $needed
    for consumer in [publish-ruby publish-github-packages publish-public] {
        assert ("build-native-libs" in ($gh | get $consumer).needs) $"($consumer) runs before the libraries exist"
    }
}

# Ruby gems are built from the workspace UniFFI libraries.
def "test workflows: ruby gems use the workspace libraries" [] {
    let steps = (open (root | path join .github workflows release.yml)).jobs.publish-ruby.steps
    assert ($steps | any { |s| ($s.with?.pattern? | default "") == "native-workspace-*" })
    assert ($steps | any { |s| ($s.run? | default "") | str contains "native-libs/workspace" })
}

# The stem_mqtt Hex package downloads its NIFs from the GitHub release, so only
# GitHub publishes it, after the release that carries them; Gitea never does.
def "test workflows: hex publishes from github after the release with every nif" [] {
    let gh = (open (root | path join .github workflows release.yml)).jobs
    assert ("build-nif" in $gh.release.needs) "the release does not wait for the NIFs"
    assert ("release" in $gh.publish-hex.needs) "hex publishes before the release exists"
    let native = open --raw (root | path join packaging elixir lib stem_mqtt native.ex)
    let built = $gh.build-nif.strategy.matrix.include | get target | sort
    let listed = $native | parse --regex '(?s)targets: ~w\((?<t>[^)]*)\)' | get 0.t | split row --regex '\s+' | where $it != "" | sort
    assert equal $listed $built "native.ex targets and the build-nif matrix differ"
    let gitea = open --raw (root | path join .gitea workflows release.yml)
    assert (not ($gitea | str contains "elixir.nu publish")) "gitea must not publish to hex"
}

# v0.4.1: `gradle publish` for GitHub Packages also staged unsigned artifacts, and
# Maven Central refused the bundle ("missing: stem-mqtt-kotlin-0.4.1.jar.asc").
def "test workflows: maven central stages only signed artifacts" [] {
    for h in [.github .gitea] {
        let steps = (open (root | path join $h workflows release.yml)).jobs.publish-kotlin.steps
        let runs = $steps | where {|s| ($s.working-directory? | default "") == "packaging/kotlin" } | each {|s| $s.run? | default "" }
        assert ($runs | all {|r| not ($r =~ 'gradle publish(\s|$)') }) $"($h): a plain gradle publish stages unsigned artifacts"
        let central = $runs | where {|r| $r | str contains publishAllPublicationsToStagingRepository } | first
        assert ($central | str starts-with "rm -rf build/staging-repo") $"($h): staging is not cleared first"
    }
}

# v0.4.1: a re-run hit 409 Conflict at GitHub Packages and never reached Maven Central.
def "test workflows: package registry publishes tolerate an existing version" [] {
    for h in [.github .gitea] {
        let steps = (open (root | path join $h workflows release.yml)).jobs | values | each {|j| $j.steps? | default [] } | flatten
        let runs = $steps | each {|s| $s.run? | default "" } | where {|r| $r =~ '(gradle publishAllPublicationsToPackagesRepository|gradle publish |twine upload --repository-url)' }
        assert ($runs | is-not-empty) $"($h): no package registry publish found"
        assert ($runs | all {|r| ($r | str contains publish_once.nu) or ($r | str contains "--skip-existing") }) $"($h): a registry publish fails on an existing version"
    }
}

# A release re-run builds the tag, whose CI scripts may be the broken ones (v0.4.1 could
# not reach Maven Central). `source` lets a manual run build from a fixed ref.
def "test workflows: release jobs check out the resolved ref" [] {
    for h in [.github .gitea] {
        let wf = open (root | path join $h workflows release.yml)
        assert ($wf.on.workflow_dispatch.inputs | columns | any {|c| $c == source }) $"($h): no source input"
        let validate = $wf.jobs.validate
        assert equal $validate.outputs.ref '${{ steps.source.outputs.sha }}'
        let source_checkout = ($validate.steps | where {|s| ($s.uses? | default "") starts-with "actions/checkout" } | first)
        assert equal $source_checkout.with.ref "${{ github.event_name == 'push' && github.sha || github.event.inputs.source || github.event.inputs.tag || github.sha }}"
        let steps = $validate.steps | enumerate
        let checkout_at = ($steps | where {|s| ($s.item.uses? | default "") starts-with "actions/checkout" } | first | get index)
        let sha_at = ($steps | where {|s| ($s.item.id? | default "") == "source" } | first | get index)
        let tag_at = ($steps | where {|s| ($s.item.id? | default "") == "resolve" } | first | get index)
        assert ($checkout_at < $sha_at and $sha_at < $tag_at) $"($h): source must be checked out before SHA capture and version validation"
        assert ($validate.steps | any {|s| ($s.run? | default "") | str contains 'nu scripts/ci/release_source.nu' })
        assert ($validate.steps | any {|s| ($s.run? | default "") | str contains 'nu scripts/ci/validate_tag.nu "$RELEASE_TAG" --check-workspace' })
        let other_jobs = ($wf.jobs | transpose name job | where name != validate)
        # Third-party generator checkouts are independently SHA-pinned; only
        # project-source checkouts must use the validated release ref.
        let checkouts = ($other_jobs | each {|j| $j.job.steps? | default [] } | flatten | where {|s| ($s.uses? | default "") starts-with "actions/checkout" })
        assert ($checkouts | is-not-empty)
        assert ($checkouts | all {|s|
            let repo = ($s.with?.repository? | default "")
            if $repo == "" {
                ($s.with?.ref? | default "") == '${{ needs.validate.outputs.ref }}'
            } else {
                $repo == "sorinirimies/uniffi-bindgen-blood" and ($s.with?.ref? | default "") == "4f6922aa6f6d74845334666ec45d5e20a2afb544"
            }
        }) $"($h): a job checks out an unapproved or mutable source"
        let delegated = ($other_jobs | where {|j| ($j.job.uses? | default "") != "" })
        assert ($delegated | all {|j| ($j.job.with?.ref? | default "") == '${{ needs.validate.outputs.ref }}' }) $"($h): a reusable job does not receive the validated SHA"
    }
    let blood = (open (root | path join .github workflows blood-gate.yml)).jobs.blood.steps
    let blood_source = ($blood | where {|s| ($s.uses? | default "") starts-with "actions/checkout" } | first)
    assert equal $blood_source.with.ref '${{ inputs.ref || github.sha }}'
    let native = (open (root | path join .github workflows native-libs.yml)).jobs.build.steps
    let native_source = ($native | where {|s| ($s.uses? | default "") starts-with "actions/checkout" } | first)
    assert equal $native_source.with.ref '${{ inputs.ref }}'
}

def "test workflows: push and tag-only dispatch verify remote tag before publication" [] {
    for h in [.github .gitea] {
        let steps = ((open (root | path join $h workflows release.yml)).jobs.release.steps | enumerate)
        let publishing = ($steps | where {|s| ($s.item.name? | default "") in ['Create GitHub Release' 'Create Gitea Release'] } | first)
        let verify = ($steps | where {|s| ($s.item.name? | default "") == 'Verify remote tag before publishing release assets' } | first)
        assert equal ($verify.index + 1) $publishing.index
        # The source override is the sole manual-dispatch exception; an empty
        # or absent source on a tag-only dispatch still runs verification.
        assert equal $verify.item.if "github.event_name == 'push' || (github.event_name == 'workflow_dispatch' && !github.event.inputs.source)"
        assert equal $verify.item.env.RELEASE_TAG '${{ needs.validate.outputs.tag }}'
        assert equal $verify.item.env.RELEASE_SHA '${{ needs.validate.outputs.ref }}'
        assert ($verify.item.run | str contains 'nu scripts/ci/verify_remote_tag.nu')
    }
}

def "test workflows: both release paths require the strict Blood gate" [] {
    let github = (open (root | path join .github workflows release.yml)).jobs
    assert equal $github.blood.with.ref '${{ needs.validate.outputs.ref }}'
    assert ('blood' in $github.test.needs)
    let gitea = (open (root | path join .gitea workflows release.yml)).jobs
    let steps = $gitea.test.steps
    assert ($steps | any {|s| ($s.run? | default "") | str contains 'nu scripts/ci/blood_setup.nu' })
    assert ($steps | any {|s| ($s.run? | default "") | str contains 'nu scripts/ci/blood_fetch_generator.nu' })
    assert ($steps | any {|s| ($s.run? | default "") | str contains 'nu scripts/ci/blood_gate.nu' })
    for job in [build-linux build-windows] { assert ('test' in ($gitea | get $job | get needs)) }
    let just = (open --raw (root | path join justfile))
    assert ($just | str contains 'push-release-all: _check-nu')
    assert ($just | str contains 'nu scripts/ci/push_release_all.nu')
    let push = (open --raw (root | path join scripts ci push_release_all.nu))
    assert ($push | str contains '^just check-release')
    assert ($push | str contains '--untracked-files=all')
    assert ($push | str contains 'ensure_unchanged $before')
}

# GitHub publishes to PyPI with Trusted Publishing; the PyPI projects trust exactly
# this workflow file and the `pypi` environment.
def "test workflows: pypi uses trusted publishing" [] {
    let wf = root | path join .github workflows release.yml
    let job = open $wf | get jobs.publish-python
    assert equal $job.environment pypi
    assert equal ($job.permissions | get id-token) write
    let pubs = $job.steps | where {|s| ($s.uses? | default "") starts-with "pypa/gh-action-pypi-publish" }
    assert equal ($pubs | each {|s| $s.with | get packages-dir }) [dist/client dist/broker]
    assert ($pubs | all {|s| $s.with | get skip-existing })
    assert not (open --raw $wf | str contains "PYPI_API_TOKEN")
}

# Every platform requires both exact artifacts, not a silently empty pattern download.
def "test workflows: release wheels and Blood facade are required and verified" [] {
    let jobs = (open (root | path join .github workflows release.yml)).jobs
    let wheels = ($jobs.test-python.steps | where {|s| ($s.uses? | default "") starts-with "actions/download-artifact" })
    assert equal ($wheels | each {|s| $s.with.name }) ['python-mqtt-client-${{ matrix.runner }}' 'python-mqtt-broker-${{ matrix.runner }}']
    let published = ($jobs.publish-python.steps | where {|s| ($s.uses? | default "") starts-with "actions/download-artifact" })
    assert equal ($published | length) 6
    assert ($published | all {|s| ($s.with.name? | default "") starts-with 'python-mqtt-' })
    assert ('build-blood-native' in $jobs.release.needs)
    let generator = ($jobs.build-blood-native.steps | where {|s| ($s.with?.repository? | default "") == "sorinirimies/uniffi-bindgen-blood" } | first)
    assert equal $generator.with.ref "4f6922aa6f6d74845334666ec45d5e20a2afb544"
    let build = $jobs.build-blood-native.steps | each {|s| $s.run? | default "" } | str join "\n"
    assert ($build | str contains 'cargo rustc --locked --release -p stem-mqtt-blood-facade')
    assert ($build | str contains 'nu scripts/test_blood_consumer.nu')
    assert ($build | str contains '--native-library "$PWD/blood-release/libmqtt_blood_facade.so"')
    assert ($build | str contains 'sha256sum --check libmqtt_blood_facade.so.sha256')
    # The Blood package fetches this archive, so the release must build and pin-check it.
    assert ($build | str contains 'nu scripts/ci/blood_native_archive.nu --release --check')
    assert (not ($build | str contains 'dtolnay/rust-toolchain@1.90.0')) "the archive bytes come from the pinned image, not a rustup toolchain"
    let upload = ($jobs.build-blood-native.steps | where {|s| ($s.uses? | default "") starts-with "actions/upload-artifact" } | first)
    assert ('blood-release/libmqtt_blood_facade-linux-x64.tar.gz' in $upload.with.path)
    assert ('blood-release/libmqtt_blood_facade-linux-x64.tar.gz.sha256' in $upload.with.path)
    let verify = ($jobs.release.steps | where {|s| ($s.name? | default "") == "Verify required release artifacts" } | first | get run)
    assert equal $verify 'bash scripts/ci/verify_release_assets.sh artifacts'
}

# The plug-in install must be proven on pull requests without the unpublished release URL.
def "test workflows: pull requests prove the plug-in install with a local mirror" [] {
    let root = root
    let job = (open ($root | path join .github workflows ci.yml)).jobs.blood-package
    assert equal $job.'runs-on' "ubuntu-latest"
    let runs = ($job.steps | each {|s| $s.run? | default "" } | str join "\n")
    assert ($runs | str contains 'nu scripts/ci/blood_native_archive.nu --release')
    assert ($runs | str contains 'nu scripts/ci/blood_plugin_smoke.nu --archive target/blood-native/libmqtt_blood_facade-linux-x64.tar.gz')
    assert (not ($runs | str contains 'releases/download'))
}

# A manual override and a re-run must not publish bytes a consumer can already pin.
def "test workflows: publication is checked against the tag and existing assets" [] {
    let root = root
    let jobs = ((open ($root | path join .github workflows release.yml)).jobs)
    let steps = ($jobs.release.steps | enumerate)
    let guard = ($steps | where {|s| ($s.item.name? | default "") == 'Verify publication against the tagged manifest and existing assets' } | first)
    let publish = ($steps | where {|s| ($s.item.name? | default "") == 'Create GitHub Release' } | first)
    assert ($guard.index < $publish.index)
    assert equal ($guard.item.run) 'nu scripts/ci/verify_release_publish.nu artifacts'
    assert equal ($guard.item.env.RELEASE_TAG) '${{ needs.validate.outputs.tag }}'
    # Nothing may skip the guard: no `if:` on it, unlike the tag check it complements.
    assert equal ($guard.item.if? | default "") ''
    assert equal ($guard.item.id) 'publish_guard'
    # No clobber path: the upload cannot overwrite an existing asset, and is skipped when the guard
    # proved the bytes are already there.
    assert equal ($publish.item.with.overwrite_files) false
    assert equal ($publish.item.if) "steps.publish_guard.outputs.skip_upload != 'true'"
    # The live assets are re-read after the upload, before any registry job can run.
    let live = ($steps | where {|s| ($s.item.name? | default "") == 'Verify the live release assets before publishing registries' } | first)
    assert ($live.index > $publish.index)
    assert equal ($live.item.run) 'nu scripts/ci/verify_release_assets_live.nu artifacts'
    for job in ['publish-crates' 'publish-python' 'publish-hex' 'publish-kotlin'] {
        let needs = (($jobs | columns | each {|c| {name: $c, needs: ($jobs | get $c | get needs? | default [])} }) | where name == $job | get -o 0.needs | default [])
        assert ('release' in $needs) $"($job) must wait for the verified release"
    }
    # The release tarball itself, not only the shared library, must install as a dependency.
    let native = (open ($root | path join .github workflows release.yml)).jobs.build-blood-native.steps
    let build = ($native | each {|s| $s.run? | default "" } | str join "\n")
    assert ($build | str contains 'nu scripts/ci/blood_plugin_smoke.nu --archive "$PWD/blood-release/libmqtt_blood_facade-linux-x64.tar.gz"')
}

# pub.dev is the one registry outside release.yml, and it must not publish past a failed gate.
def "test workflows: pub.dev waits for the release workflow for the same commit" [] {
    let root = root
    let workflow = (open ($root | path join .github workflows publish-pubdev.yml))
    # OIDC context: still triggered by the tag push, not by workflow_run.
    assert ('tags' in $workflow.on.push)
    let id_token = ($workflow.jobs.publish.permissions.'id-token')
    assert equal $id_token 'write'
    let steps = ($workflow.jobs.publish.steps | enumerate)
    let publish = ($steps | where {|s| ($s.item.name? | default "") == 'Publish' } | first)
    let gate = ($steps | where {|s| ($s.item.name? | default "") == 'Wait for the release gate for this tag' } | first)
    assert ($gate.index < $publish.index)
    # The lookup must key on the tag as well as the commit: two tags can share one commit, so a
    # commit-only match could accept an older tag's success for this tag's version.
    assert ($gate.item.run | str contains 'gh run list --workflow release.yml --branch "$TAG" --event push --commit "$SHA"')
    assert ($gate.item.run | str contains 'headSha')
    assert ($gate.item.run | str contains 'timed out waiting')
    assert equal $workflow.jobs.publish.permissions.actions 'read'
    # The tag and its peeled commit come from a resolver step that runs first.
    let resolve = ($steps | where {|s| ($s.item.name? | default "") == 'Resolve the tag being published' } | first)
    assert ($resolve.index < $gate.index)
    assert equal ($resolve.item.id) 'tag'
    let body = $resolve.item.run
    assert ($body | str contains 'REF_TYPE')
    assert ($body | str contains 'INPUT_VERSION')
    assert ($body | str contains 'select a release tag, not a branch')
    let checkout = ($steps | where {|s| ($s.item.uses? | default '') | str starts-with 'actions/checkout@' } | first)
    assert equal $checkout.item.with.ref '${{ steps.tag.outputs.sha }}'
    assert ($body | str contains 'requested version')
    # An annotated tag is peeled before the run lookup.
    assert ($body | str contains 'git/tags/$sha')
    # The published version is the resolved tag's version, not the raw ref name.
    let version = ($steps | where {|s| ($s.item.name? | default "") == 'Resolve the version' } | first)
    assert equal $version.item.env.VERSION '${{ steps.tag.outputs.version }}'
}

# The required filenames must track every actual workflow build matrix entry.
def "test workflows: release verifier covers each produced matrix asset" [] {
    let root = root
    let jobs = (open ($root | path join .github workflows release.yml)).jobs
    let version = "1.2.3"
    let broker = ($jobs.build-broker.strategy.matrix.include | each {|row|
        let ext = if $row.suffix == ".exe" { "zip" } else { "tar.gz" }
        $"mqtt-broker-($version)-($row.target).($ext)"
    })
    let client = ($jobs.build-client.strategy.matrix.include | each {|row|
        let ext = if $row.ext == "dll" { "zip" } else { "tar.gz" }
        $"mqtt-client-($version)-($row.target).($ext)"
    })
    let nif = ($jobs.build-nif.strategy.matrix.include | each {|row|
        $"($row.final)-v($version)-nif-2.15-($row.target).($row.ext).tar.gz"
    })
    let bindings = ($jobs.bindings.strategy.matrix.language | each {|lang| $"bindings-($lang).zip" })
    let packages = [kotlin-publish-inputs.tar.gz $"stem-mqtt-kotlin-($version).jar" $"stem-mqtt-android-($version).aar" $"StemMqttSwift-($version).zip"]
    let actual = (with-env {RELEASE_VERSION: $version} { ^bash ($root | path join scripts ci verify_release_assets.sh) --list-non-python | lines | sort })
    assert equal $actual ([$broker $client $nif $bindings $packages] | flatten | sort)
    let broker_package = ($jobs.build-broker.steps | where {|step| ($step.name? | default "") == "Package" } | first | get run)
    let client_package = ($jobs.build-client.steps | where {|step| ($step.name? | default "") == "Package" } | first | get run)
    let nif_package = ($jobs.build-nif.steps | where {|step| ($step.name? | default "") == "Package" } | first | get run)
    let binding_package = ($jobs.bindings.steps | where {|step| ($step.name? | default "") == "Validate and zip bindings" } | first | get run)
    let kotlin_package = ($jobs.build-kotlin.steps | where {|step| ($step.name? | default "") == "Validate and stage publication inputs" } | first | get run)
    assert ($broker_package | str contains 'out="mqtt-broker-${{ needs.validate.outputs.version }}-${{ matrix.target }}"')
    assert ($client_package | str contains 'out="mqtt-client-${{ needs.validate.outputs.version }}-${{ matrix.target }}"')
    assert ($nif_package | str contains 'name="${{ matrix.final }}-v${{ needs.validate.outputs.version }}-nif-2.15-${{ matrix.target }}.${{ matrix.ext }}"')
    assert ($binding_package | str contains 'zip -qr "bindings-${{ matrix.language }}.zip"')
    for name in ['kotlin-publish-inputs.tar.gz' 'stem-mqtt-kotlin-${{ needs.validate.outputs.version }}.jar' 'stem-mqtt-android-${{ needs.validate.outputs.version }}.aar'] {
        assert ($kotlin_package | str contains $name)
    }
    let swift = (open --raw ($root | path join packaging swift build_xcframework.sh))
    assert ($swift | str contains 'StemMqttSwift-${version}.zip')
    let build = ($jobs.build-blood-native.steps | each {|step| $step.run? | default "" } | str join "\n")
    assert ($build | str contains 'blood_glibc_requirement.sh blood-release/libmqtt_blood_facade.so > blood-release/blood-facade-glibc.txt')
    let upload = ($jobs.build-blood-native.steps | where {|step| ($step.uses? | default "") starts-with "actions/upload-artifact" } | first)
    assert ($upload.with.path | str contains 'blood-release/blood-facade-glibc.txt')
}

# Only the newest release keeps its binaries, on both hosts, right after the release
# is created (notes and tags stay).
def "test workflows: releases prune older binaries" [] {
    for h in [.github .gitea] {
        let steps = open (root | path join $h workflows release.yml) | get jobs.release.steps
        let names = $steps | get -o name
        let create = $names | enumerate | where {|s| ($s.item | default "") =~ "^Create (GitHub|Gitea) Release$" } | get index | first
        let prune = $names | enumerate | where item == "Keep binaries only on the newest release" | get index
        assert equal ($prune | length) 1 $"($h): no prune step"
        assert ($prune.0 > $create) $"($h): prune runs before the release exists"
        assert str contains ($steps | get $prune.0 | get run) "scripts/ci/prune_releases.nu ${{ needs.validate.outputs.tag }}"
    }
}

def "test workflows: the msrv job pins the toolchain from Cargo.toml without a version ref" [] {
    let cargo = open (root | path join Cargo.toml)
    let msrv = $cargo | get -o workspace.package.rust-version | default ($cargo | get -o package.rust-version)
    let step = open (root | path join .github workflows ci.yml) | get jobs.msrv.steps
        | where {|s| ($s | get -o uses | default "") | str starts-with "dtolnay/rust-toolchain" } | first
    # A version ref (@1.90) is something Dependabot bumps; @master + toolchain is not.
    assert equal $step.uses "dtolnay/rust-toolchain@master"
    assert equal ($step.with.toolchain | into string) $msrv
}

# Gitea checks the MSRV too, with the same toolchain and commands as GitHub.
def "test workflows: gitea checks the msrv like github" [] {
    let gh = open (root | path join .github workflows ci.yml) | get jobs.msrv.steps
    let gt = open (root | path join .gitea workflows ci.yml) | get jobs.msrv.steps
    let msrv = $gh | where {|s| ($s.with?.toolchain? | default null) != null } | first | get with.toolchain | into string
    let install = $gt | where {|s| ($s.name? | default "") starts-with "Install Rust" } | first
    assert ($install.run | str contains $"--default-toolchain ($msrv) ") "gitea installs the msrv toolchain"
    let checks = {|steps| $steps | where {|s| ($s.run? | default "") starts-with "cargo " } | get run }
    assert equal (do $checks $gt) (do $checks $gh)
}

# Every language test_bindings.nu smoke-tests runs in CI, on both hosts.
def "test workflows: every smoke-tested language runs in ci on both hosts" [] {
    use ../test_bindings.nu [TESTED]
    for host in [.github .gitea] {
        let matrix = (open (root | path join $host workflows ci.yml)).jobs.test-bindings-runtime.strategy.matrix.language
        assert equal ($matrix | sort) ($TESTED | sort) $"($host) runtime matrix"
    }
}

# Every event still runs Darling and retains its diagnostics.
def "test workflows: darling runs on all events" [] {
    let jobs = (open (root | path join .github workflows ci.yml)).jobs
    assert equal $jobs.test.strategy.matrix.os [ubuntu-latest]
    assert (($jobs.test-darling.if? | default "") == "")
    let trial = $jobs.test-darling
    assert equal $trial.name "test (macOS x86_64 via Darling)"
    assert equal $trial.runs-on "ubuntu-24.04"
    assert (($trial.continue-on-error? | default false) == false)
    assert equal $trial.permissions {contents: read}
    assert ($trial.steps | any {|s| ($s.run? | default "") | str contains 'darling_tests.nu docker darling-trial' })
    assert (not ($trial.steps | any {|s| ($s.run? | default "") | str contains '--allow-fail' }))
    let upload = $trial.steps | where name? == "Upload Darling trial results" | first
    assert equal $upload.if "always()"
}

# The two emulator-incompatible callback panic tests must never disappear from
# PR/push coverage, while their nonpanic factory cases stay enabled in Darling.
def "test workflows: native macos runs the exact darling panic exceptions" [] {
    let wf = open (root | path join .github workflows ci.yml)
    let events = $wf.on | columns
    assert ('pull_request' in $events)
    assert ('push' in $events)
    assert equal $wf.on.push.branches [main master develop]
    let job = $wf.jobs.test-macos-panic
    assert equal $job.runs-on macos-latest
    assert (($job.if? | default '') == '')
    assert (($job.needs? | default []) | is-empty)
    assert (($job.continue-on-error? | default false) == false)
    assert ($job.steps | all {|s| (($s.if? | default '') == '') and (($s.continue-on-error? | default false) == false) })
    let commands = $job.steps | get -o run | compact | str join "\n"
    assert ($commands | str contains 'cargo test --locked -p stem-mqtt-client --test robustness_panic -- --test-threads=1')
    assert (not ($commands | str contains '--skip'))
    let tests = [panicking_verifier_is_refused exchange_factory_refusal_panic_and_static_conflict_fail_closed]
    let src = open --raw (root | path join crates mqtt-client tests robustness_panic.rs)
    assert (not ($src | str contains '#[ignore'))
    let skips = open (root | path join scripts ci darling_skip.toml)
    assert (not ($skips.skip_binary | any {|s| $s.name == 'robustness_panic' }))
    for test in $tests {
        assert ($src | str contains $"async fn ($test)()")
        assert ($commands | str contains $"grep -Fx '($test): test'")
        assert equal (($skips.skip | where test == $test) | length) 1
    }
    let nonpanic = 'exchange_factory_refusal_and_static_conflict_fail_closed'
    let exchange = open --raw (root | path join crates mqtt-client tests robustness_exchange.rs)
    assert ($exchange | str contains $"async fn ($nonpanic)()")
    assert (not ($skips.skip | any {|s| $nonpanic | str contains $s.test }))
}

# Only the deliberate poison and the observed Darling-incompatible Will
# restart case move to native macOS; owner uniqueness and exhaustion stay on Darling.
def "test workflows: native macos runs the exact poison and will exceptions" [] {
    let wf = open (root | path join .github workflows ci.yml)
    let job = $wf.jobs.test-macos-panic
    assert equal $job.runs-on macos-latest
    assert (($job.if? | default '') == '')
    assert (($job.needs? | default []) | is-empty)
    assert (($job.continue-on-error? | default false) == false)
    let steps = $job.steps | where name? == 'Verify and run mutex-poison and Will restart regressions'
    assert equal ($steps | length) 1
    let step = $steps | first
    assert (($step.if? | default '') == '')
    assert (($step.continue-on-error? | default false) == false)
    let commands = $step.run
    let poison = 'qos2_session::tests::owner_ids_fail_closed_when_counter_mutex_is_poisoned'
    let will = 'admitted_will_callback_may_complete_after_broker_restart'
    assert ($commands | str contains 'set -o pipefail')
    assert ($commands | str contains $"owner='($poison)'")
    assert ($commands | str contains $"will='($will)'")
    assert ($commands | str contains 'cargo test --locked -p stem-mqtt-client-blocking --all-features --lib -- --list')
    assert ($commands | str contains 'cargo test --locked -p stem-mqtt-client-blocking --all-features --lib -- --exact "$owner"')
    assert ($commands | str contains 'cargo test --locked -p stem-mqtt-broker --all-features --test wire -- --list')
    assert ($commands | str contains 'cargo test --locked -p stem-mqtt-broker --all-features --test wire -- --exact "$will"')
    assert ($commands | str contains 'grep -Fx "$owner: test"')
    assert ($commands | str contains 'grep -Fx "$will: test"')
    assert equal (($commands | lines | where {|line| $line | str contains "grep -E '^test result: ok\\. 1 passed; 0 failed; 0 ignored;'" }) | length) 2
    assert (not ($commands | str contains '--skip'))
    let skips = open (root | path join scripts ci darling_skip.toml)
    for test in [$poison $will] {
        assert equal (($skips.skip | where test == $test) | length) 1
    }
    let nonpanic = 'qos2_session::tests::owner_ids_are_unique_concurrently_and_fail_closed_at_exhaustion'
    assert (not ($skips.skip | any {|s| $nonpanic | str contains $s.test }))
    let owner_src = open --raw (root | path join crates mqtt-client-blocking src qos2_session.rs)
    let will_src = open --raw (root | path join crates mqtt-broker tests wire.rs)
    assert ($owner_src | str contains 'fn owner_ids_are_unique_concurrently_and_fail_closed_at_exhaustion()')
    assert ($owner_src | str contains 'fn owner_ids_fail_closed_when_counter_mutex_is_poisoned()')
    assert ($will_src | str contains $"async fn ($will)()")
    assert (not ($owner_src | str contains '#[ignore]'))
    assert (not ($will_src | str contains '#[ignore]'))
}

def "test workflows: darling updates require hosted verification before publishing" [] {
    let wf = open (root | path join .github workflows darling-update.yml)
    let verify = $wf.jobs.verify
    let publish = $wf.jobs.publish
    assert equal $wf.permissions.contents read
    assert equal $verify.runs-on ubuntu-24.04
    assert equal $verify.steps.0.with.persist-credentials false
    assert not (($verify | to yaml) | str contains 'secrets.GH_PAT')
    let commands = $verify.steps | get -o run | compact
    assert ($commands | any {|r| $r | str contains 'darling_update.nu apply --only darling' })
    assert ($commands | any {|r| $r | str contains 'darling_tests.nu docker darling-update-results --rebuild' })
    assert equal $publish.needs verify
    assert equal $publish.if "needs.verify.outputs.changed == 'true'"
    assert ($publish.steps | any {|s| ($s.run? | default '') | str contains 'gh pr merge --auto --squash' })
}

def main [] { run-tests }
