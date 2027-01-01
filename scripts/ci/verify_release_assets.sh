#!/usr/bin/env bash
# Validate the downloaded release set before making any public API write.
set -euo pipefail
: "${RELEASE_SHA:?missing RELEASE_SHA}" "${RELEASE_VERSION:?missing RELEASE_VERSION}"
cd "${1:?usage: verify_release_assets.sh ARTIFACT_DIRECTORY}"
test -s libmqtt_blood_facade.so
test -s libmqtt_blood_facade.so.sha256
test "$(cat blood-facade-source.txt)" = "$RELEASE_SHA"
# Do not let a malformed manifest validate an unrelated filename or no file.
if ! grep -Eq '^[0-9a-f]{64}  libmqtt_blood_facade\.so$' libmqtt_blood_facade.so.sha256 || [ "$(wc -l < libmqtt_blood_facade.so.sha256)" -ne 1 ]; then
  echo "Invalid Blood facade checksum manifest" >&2
  exit 1
fi
sha256sum --check libmqtt_blood_facade.so.sha256
for crate in client broker; do
  for platform in manylinux macosx win; do
    compgen -G "stem_mqtt_${crate}-${RELEASE_VERSION}-*${platform}*.whl" >/dev/null || {
      echo "Missing $crate $platform wheel; re-run all release jobs to rebuild missing artifacts" >&2
      exit 1
    }
  done
done
