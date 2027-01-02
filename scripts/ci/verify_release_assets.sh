#!/usr/bin/env bash
# Validate the downloaded release set before making any public API write.
set -euo pipefail
: "${RELEASE_VERSION:?missing RELEASE_VERSION}"

# Names follow the workflow's build-broker/build-client/build-nif matrices,
# bindings matrix, build-kotlin and packaging/swift/build_xcframework.sh.
list_non_python() {
  local target ext prefix nif_ext lang
  for target in x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu x86_64-apple-darwin aarch64-apple-darwin x86_64-pc-windows-msvc; do
    ext=tar.gz; prefix=libstem_mqtt_nif; nif_ext=so
    if [[ $target == *windows* ]]; then ext=zip; prefix=stem_mqtt_nif; nif_ext=dll; fi
    printf 'mqtt-broker-%s-%s.%s\n' "$RELEASE_VERSION" "$target" "$ext"
    printf 'mqtt-client-%s-%s.%s\n' "$RELEASE_VERSION" "$target" "$ext"
    printf '%s-v%s-nif-2.15-%s.%s.tar.gz\n' "$prefix" "$RELEASE_VERSION" "$target" "$nif_ext"
  done
  for lang in kotlin swift python c cpp zig lua; do printf 'bindings-%s.zip\n' "$lang"; done
  printf '%s\n' 'kotlin-publish-inputs.tar.gz' \
    "stem-mqtt-kotlin-${RELEASE_VERSION}.jar" \
    "stem-mqtt-android-${RELEASE_VERSION}.aar" \
    "StemMqttSwift-${RELEASE_VERSION}.zip"
}
if [[ ${1:-} == --list-non-python ]]; then list_non_python; exit; fi
: "${RELEASE_SHA:?missing RELEASE_SHA}"
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo_root=$(cd "$script_dir/../.." && pwd)
# Read the manifest pin before entering the artifact directory. Rollout stage 1 ships the archive
# asset without a manifest pin (the one-step install arrives once the native release exists), so an
# absent pin skips only the pin comparison.
archive_pin=$(sed -n 's/.*sha256: "\([0-9a-f]\{64\}\)".*/\1/p' "$repo_root/packages/blood/stem_mqtt/package.blood")
cd "${1:?usage: verify_release_assets.sh ARTIFACT_DIRECTORY}"
test -s libmqtt_blood_facade.so
test -s libmqtt_blood_facade.so.sha256
cmp -s blood-facade-source.txt <(printf '%s\n' "$RELEASE_SHA")
# Compare bytes, not line count: reject even an unterminated trailing line.
if ! cmp -s libmqtt_blood_facade.so.sha256 <(sha256sum libmqtt_blood_facade.so); then
  echo 'Invalid Blood facade checksum or checksum manifest' >&2
  exit 1
fi
sha256sum --check libmqtt_blood_facade.so.sha256
# `blood pkg add` fetches this archive; its SHA-256 is committed in the package manifest, so a
# mismatch here would break every consumer's link rather than merely ship the wrong library.
archive=libmqtt_blood_facade-linux-x64.tar.gz
test -s $archive
cmp -s $archive.sha256 <(sha256sum $archive)
if [ -n "$archive_pin" ]; then
  test "$(sha256sum $archive | cut -d' ' -f1)" = "$archive_pin" || {
    echo "native archive does not match the SHA-256 pinned in package.blood" >&2; exit 1; }
else
  echo "note: package.blood pins no native archive yet; publishing the asset for later rollouts"
fi
expected_glibc=$(bash "$script_dir/blood_glibc_requirement.sh" libmqtt_blood_facade.so)
if ! cmp -s blood-facade-glibc.txt <(printf '%s\n' "$expected_glibc"); then
  echo 'Blood facade glibc manifest does not match the ELF requirements' >&2
  exit 1
fi
while IFS= read -r name; do
  if [[ ! -s $name ]]; then
    echo "Missing required release asset: $name; re-run all release jobs to rebuild missing artifacts" >&2
    exit 1
  fi
done < <(list_non_python)
for crate in client broker; do
  for platform in manylinux macosx win; do
    shopt -s nullglob
    matches=(stem_mqtt_${crate}-${RELEASE_VERSION}-*${platform}*.whl)
    found=false
    for wheel in "${matches[@]}"; do [[ -s $wheel ]] && found=true; done
    if [[ $found != true ]]; then
      echo "Missing $crate $platform wheel; re-run all release jobs to rebuild missing artifacts" >&2
      exit 1
    fi
  done
done
