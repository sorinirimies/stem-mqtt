#!/usr/bin/env bash
# Report a conservative GLIBC symbol/ABI floor for this Linux x86-64 DSO.
# This is not a proof of runtime portability or a test of older distributions.
set -euo pipefail
export LC_ALL=C
lib=${1:?usage: blood_glibc_requirement.sh LIBRARY}
header=$(readelf --file-header "$lib")
grep -Eq 'Class:[[:space:]]+ELF64' <<< "$header"
grep -Eq 'Type:[[:space:]]+DYN' <<< "$header"
grep -Eq 'Machine:[[:space:]]+Advanced Micro Devices X86-64' <<< "$header"
names=$(readelf --version-info "$lib" | sed -nE 's/.*Name: (GLIBC_[^[:space:]]+).*/\1/p')
test -n "$names" || { echo 'No GLIBC version requirements found' >&2; exit 1; }
versions=()
while IFS= read -r name; do
  case "$name" in
    GLIBC_ABI_DT_RELR) versions+=(2.36) ;; # glibc introduced DT_RELR in 2.36
    *)
      if [[ $name =~ ^GLIBC_([0-9]+(\.[0-9]+)+)$ ]]; then
        versions+=("${BASH_REMATCH[1]}")
      else
        echo "Unknown glibc ABI requirement: $name" >&2
        exit 1
      fi ;;
  esac
done <<< "$names"
minimum=$(printf '%s\n' "${versions[@]}" | sort -V | tail -1)
printf 'GLIBC_minimum=%s\n' "$minimum"
