#!/bin/sh
# Build the static native archive. Run this *inside* the pinned image (see
# blood_native_archive.nu): the archive bytes depend on the archiver as well as on rustc, so the
# container — rustc, GNU ar, tar and gzip from one immutable digest — is the build identity.
#
#   sh scripts/ci/blood_native_archive.sh --release --out-dir /w/target/blood-native
#
# Prints the checksum line and leaves <asset> plus <asset>.sha256 in the output directory.
set -eu

profile="release"
out="$(pwd)/target/blood-native"
while [ "$#" -gt 0 ]; do
    case "$1" in
        --release) profile=release ;;
        --dev) profile=dev ;;
        --out-dir) shift; out=$1 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
    shift
done

root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$root"
asset=libmqtt_blood_facade-linux-x64.tar.gz

{
    rustc -vV | sed -n '1,2p'
    echo "ar: $(ar --version | sed -n 1p)"
    echo "tar: $(tar --version | sed -n 1p)"
    echo "gzip: $(gzip --version | sed -n 1p)"
} >&2

target=${CARGO_TARGET_DIR:-$root/target}
export CARGO_TARGET_DIR="$target"
# Debug info records absolute paths, so it has to go for the bytes to be reproducible.
if [ "$profile" = release ]; then
    CARGO_PROFILE_RELEASE_STRIP=debuginfo cargo rustc --locked --release \
        -p stem-mqtt-blood-facade --lib --crate-type staticlib >&2
else
    CARGO_PROFILE_DEV_STRIP=debuginfo cargo rustc --locked \
        -p stem-mqtt-blood-facade --lib --crate-type staticlib >&2
fi

lib="$target/$profile/libmqtt_blood_facade.a"
[ -s "$lib" ] || { echo "missing static library: $lib" >&2; exit 1; }

mkdir -p "$out"
stage="$out/stage"
rm -rf "$stage"
mkdir -p "$stage/lib"
cp "$lib" "$stage/lib/libmqtt_blood_facade.a"
# Fixed member order, ownership and mtime; gzip without a name or timestamp header.
tar --create --file "$out/payload.tar" --directory "$stage" \
    --sort=name --owner=0 --group=0 --numeric-owner --mtime=@0 lib
gzip -9 -n -c "$out/payload.tar" > "$out/$asset"
rm -f "$out/payload.tar"
rm -rf "$stage"
(cd "$out" && sha256sum "$asset" > "$asset.sha256")
cat "$out/$asset.sha256"
