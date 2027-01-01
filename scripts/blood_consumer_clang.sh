#!/bin/sh
# Private test-fixture compiler wrapper. Blood 0.0.29's pure native test cohort
# drops LD_LIBRARY_PATH even when it links the provider. Embed the *staged test
# library's absolute path* in the executable instead; never use this wrapper as
# an installed compiler or for distributed binaries.
set -eu
: "${BLOOD_CONSUMER_CLANG:?}"
: "${BLOOD_CONSUMER_LIBDIR:?}"
: "${BLOOD_CONSUMER_COHORT_MARKER:?}"
: "${BLOOD_CONSUMER_LINK_TRACE:?}"
link_provider=false
output=
previous=
for arg do
    if [ "$previous" = -o ]; then output=$arg; fi
    case "$arg" in -lmqtt_blood_facade) link_provider=true ;; esac
    previous=$arg
done
if [ "$link_provider" = false ]; then
    exec "$BLOOD_CONSUMER_CLANG" "$@"
fi
printf 'provider link via %s; output=%s\n' "$BLOOD_CONSUMER_CLANG" "$output" >> "$BLOOD_CONSUMER_LINK_TRACE"
"$BLOOD_CONSUMER_CLANG" "$@" -Xlinker -rpath -Xlinker "$BLOOD_CONSUMER_LIBDIR"
case "$output" in
    */.k2-cohort.blood-tmp-*/*)
        # Prove the actual linked test cohort carries the intended RUNPATH;
        # the caller also requires a marker for each tested dependency kind.
        if ! readelf -d "$output" | grep -E '\((RUNPATH|RPATH)\)' | grep -F "[$BLOOD_CONSUMER_LIBDIR]" >/dev/null; then
            printf 'cohort runpath verification failed: %s\n' "$output" >> "$BLOOD_CONSUMER_LINK_TRACE"
            echo "Blood consumer cohort lacks the fixture runpath" >&2
            exit 1
        fi
        printf 'cohort runpath verified: %s\n' "$output" >> "$BLOOD_CONSUMER_LINK_TRACE"
        printf 'verified\n' >> "$BLOOD_CONSUMER_COHORT_MARKER"
        ;;
esac
